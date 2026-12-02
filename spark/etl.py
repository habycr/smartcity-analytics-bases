"""Spark 4: RAW JSONL -> curated Parquet, rechazos y métricas reconciliables."""
import argparse,json,os,time
from pathlib import Path
from functools import reduce
from operator import or_
from pyspark.sql import SparkSession, functions as F, types as T, Window
from spark.contrato import ESQUEMA_LECTURAS, validar_lecturas
from etl.export_mongo import digest,COLLECTIONS

TEXT=('registro_id','lectura_id','evento_ref','sensor_id','zona_id','tipo_sensor','variable','valor','unidad','fecha_utc','fuente','latitud','longitud','unidad_original','coleccion','categoria','severidad','estado','descripcion','umbral','bson_original','_corrupt_record')
RAW=T.StructType([T.StructField(k,T.StringType(),True) for k in TEXT]+[T.StructField('sintetico',T.BooleanType(),True)])
DEC=r'^-?(0|[1-9][0-9]{0,11})(\.[0-9]{1,6})?$'
UTC=r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z$'
UNITS={'pm25':'µg/m³','pm10':'µg/m³','temperatura':'°C','co2':'ppm','humedad':'%','vehiculos':'vehículos','velocidad':'km/h','congestion':'%','tiempo_viaje':'min','energia_intervalo':'kWh'}

def bad_text(k):return F.col(k).isNull() | (F.length(F.trim(F.col(k)))==0)
def read_raw(s,paths):
    # Leer texto primero conserva también líneas JSON inválidas y su archivo.
    return s.read.text(paths).select(F.col('value').alias('raw_line'),F.input_file_name().alias('archivo')).select('*',F.from_json('raw_line',RAW,{'mode':'PERMISSIVE','columnNameOfCorruptRecord':'_corrupt_record'}).alias('r')).select('raw_line','archivo','r.*')

def clean(df,collection):
    df=df.withColumn('fecha_utc',F.when(F.col('fecha_utc').rlike(UTC),F.try_to_timestamp('fecha_utc',F.lit("yyyy-MM-dd'T'HH:mm:ss[.SSSSSS]X"))))
    for k in ('valor','umbral','latitud','longitud'):
        df=df.withColumn(k+'_texto',F.col(k)).withColumn(k,F.when(F.col(k).rlike(DEC),F.expr(f'try_cast({k} as decimal(18,6))')))
    df=df.withColumn('unidad',F.when(F.col('unidad').isin('ug/m3','µg/m3','μg/m³'),F.lit('µg/m³')).otherwise(F.col('unidad')))
    required=['registro_id','zona_id','fuente']
    if collection!='incidentes':required+=['sensor_id']
    if collection=='lecturas':required+=['lectura_id','tipo_sensor','variable','unidad']
    if collection in ('eventos','incidentes'):required+=['categoria']
    if collection=='alertas':required+=['variable','unidad','estado']
    if collection=='incidentes':required+=['descripcion']
    invalid=reduce(or_,[bad_text(k) for k in required]) | F.col('sintetico').isNull() | F.col('fecha_utc').isNull()
    coord=(F.col('latitud_texto').isNotNull() | F.col('longitud_texto').isNotNull()) & (F.col('latitud').isNull() | F.col('longitud').isNull() | (F.abs('latitud')>90) | (F.abs('longitud')>180))
    reason=F.when(F.col('_corrupt_record').isNotNull() | F.col('coleccion').isNull() | (F.col('coleccion')!=collection),'JSON_o_coleccion_invalida').when(invalid,'campo_obligatorio_o_fecha').when(coord,'coordenadas_invalidas')
    if collection in ('lecturas','alertas'):
        unit_bad=reduce(or_,[(F.col('variable')==k)&(F.col('unidad')!=v) for k,v in UNITS.items()])
        reason=reason.when(F.col('valor').isNull(),'decimal_invalido').when(unit_bad,'unidad_incompatible')
        reason=reason.when(F.col('variable').isin('humedad','congestion') & ~F.col('valor').between(0,100),'porcentaje_fuera_de_rango')
        reason=reason.when(F.col('variable').isin('vehiculos','velocidad','tiempo_viaje','energia_intervalo','co2') & (F.col('valor')<0),'valor_negativo_invalido')
    if collection=='eventos':reason=reason.when(F.col('severidad').isNull() | ~F.col('severidad').isin('informativa','advertencia','critica'),'severidad_invalida')
    if collection=='alertas':reason=reason.when(F.col('umbral').isNull() | ~F.col('estado').isin('pendiente','atendida','descartada'),'alerta_invalida')
    tagged=df.withColumn('motivo',reason.otherwise(F.lit(None).cast('string')))
    rejected=tagged.where(F.col('motivo').isNotNull())
    valid=tagged.where(F.col('motivo').isNull())
    # Identidad repetida con contenido diferente: todas las versiones van a rechazo.
    cols=[k for k in valid.columns if k not in ('archivo','raw_line','bson_original','motivo','_corrupt_record')]
    valid=valid.withColumn('_firma',F.sha2(F.to_json(F.struct(*cols),{'ignoreNullFields':'false'}),256))
    counts=valid.groupBy('registro_id').agg(F.countDistinct('_firma').alias('_versiones'))
    valid=valid.join(counts,'registro_id')
    conflicts=valid.where(F.col('_versiones')>1).withColumn('motivo',F.lit('id_en_conflicto'))
    ranked=valid.where(F.col('_versiones')==1).withColumn('_rn',F.row_number().over(Window.partitionBy('registro_id').orderBy('_firma','archivo','raw_line')))
    duplicates=ranked.where('_rn > 1').withColumn('motivo',F.lit('duplicado_exacto'))
    accepted=ranked.where('_rn = 1')
    fields=['registro_id','archivo','raw_line','motivo']
    rejects=rejected.select(*fields).unionByName(conflicts.select(*fields))
    duplicates=duplicates.select(*fields)
    if collection=='lecturas':
        # Misma observación física con distinto ID: no contar dos veces. Se separan
        # condiciones originales EPA y naturaleza, nunca se mezclan fuentes.
        keys=['sensor_id','zona_id','variable','fecha_utc','fuente','sintetico','unidad','unidad_original']
        accepted=accepted.withColumn('_natural',F.sha2(F.to_json(F.struct(*keys),{'ignoreNullFields':'false'}),256))
        variants=accepted.groupBy('_natural').agg(F.countDistinct('valor').alias('_valores'))
        accepted=accepted.join(variants,'_natural')
        rejects=rejects.unionByName(accepted.where('_valores > 1').withColumn('motivo',F.lit('observacion_conflictiva')).select(*fields))
        ranked=accepted.where('_valores = 1').withColumn('_natural_rn',F.row_number().over(Window.partitionBy('_natural').orderBy('registro_id')))
        duplicates=duplicates.unionByName(ranked.where('_natural_rn > 1').withColumn('motivo',F.lit('duplicado_observacion')).select(*fields))
        accepted=ranked.where('_natural_rn = 1')
    return accepted,rejects,duplicates

def curated(df,c):
    geo=[F.col(k).cast('decimal(9,6)').alias(k) for k in ('latitud','longitud')]
    if c=='lecturas':return df.select(*ESQUEMA_LECTURAS.names,*geo,'unidad_original')
    if c=='eventos':return df.select(F.col('registro_id').alias('evento_id'),'sensor_id','zona_id','categoria','severidad','fecha_utc','fuente','sintetico','lectura_id',*geo)
    cols=['sensor_id','zona_id','fecha_utc','fuente','sintetico']+(['variable','valor','umbral','unidad','estado','evento_ref'] if c=='alertas' else ['categoria','descripcion'])
    return df.select(F.col('registro_id').alias('alerta_id' if c=='alertas' else 'incidente_id'),*cols,*geo)

def session(master='local[2]'):
    return SparkSession.builder.master(master).appName('SmartCity-ETL').config('spark.sql.session.timeZone','UTC').config('spark.sql.timestampType','TIMESTAMP_LTZ').config('spark.sql.ansi.enabled','true').config('spark.sql.shuffle.partitions','8').config('spark.sql.parquet.outputTimestampType','TIMESTAMP_MICROS').config('spark.hadoop.dfs.client.use.datanode.hostname',os.getenv('SMARTCITY_HDFS_HOSTNAMES','false')).getOrCreate()

def uri(path):
    return path if '://' in path else Path(path).resolve().as_uri()

def input_manifest(s, path):
    path=uri(path).rstrip('/')
    if path.startswith('hdfs://'):
        lines=s.read.text(path+'/manifiesto.json').limit(2).collect()
        if len(lines)!=1:raise ValueError('Manifiesto HDFS debe ser JSON de una línea')
        m=json.loads(lines[0].value)
        verification='HDFS: estado y conteos; SHA de origen registrado al subir (verificar recuperación aparte)'
    else:
        # Java File URI / Python local conversion compatible Windows/Linux.
        from urllib.parse import urlsplit,unquote
        from urllib.request import url2pathname
        local=Path(url2pathname(urlsplit(path).path))
        m=json.loads((local/'manifiesto.json').read_text(encoding='utf-8'))
        for c in COLLECTIONS:
            p=local/(c+'.jsonl');expected=m['archivos'][p.name]
            if digest(p)!=expected['sha256'] or p.stat().st_size!=expected['bytes']:raise ValueError('Hash/tamaño de RAW distinto del manifiesto')
        verification='SHA-256 local verificado'
    if m.get('estado')!='COMPLETADO' or set(m['archivos'])!={c+'.jsonl' for c in COLLECTIONS}:raise ValueError('Entrada incompleta')
    return path,m,verification

def run(s,raw,output,extra=(),min_readings=0):
    start=time.perf_counter();root=Path(output).resolve();root.mkdir(parents=True,exist_ok=False)
    m={'estado':'EN_PROCESO','motor':'Apache Spark','version':s.version,'entrada':raw,'colecciones':{},'minimo_lecturas':min_readings}
    try:
        inputs=[input_manifest(s,p) for p in (raw,*extra)]
        if len({p for p,_,_ in inputs})!=len(inputs):raise ValueError('Entrada repetida')
        m['entradas']=[{'ruta':p,'verificacion':v,'manifiesto':man} for p,man,v in inputs]
        m['bytes_raw_total']=sum(a['bytes'] for _,man,_ in inputs for a in man['archivos'].values())
        for c in COLLECTIONS:
            paths=[p+'/'+c+'.jsonl' for p,_,_ in inputs]
            expected=sum(man['archivos'][c+'.jsonl']['filas'] for _,man,_ in inputs)
            data=read_raw(s,paths).persist();n=data.count()
            if n!=expected:raise ValueError('Filas Spark no coinciden con manifiestos: '+c)
            a,r,d=clean(data,c);a=a.persist();r=r.persist();d=d.persist()
            try:
                out=curated(a,c);na=a.count();nr=r.count();nd=d.count()
                if n!=na+nr+nd:raise ValueError('Conteos no reconcilian')
                if c=='lecturas':validar_lecturas(out)
                for name,frame in [('curated',out),('rechazos',r),('duplicados',d)]:frame.write.mode('errorifexists').parquet((root/name/c).as_uri())
                m['colecciones'][c]={'entrada':n,'aceptados':na,'rechazados':nr,'duplicados':nd,'fuentes':[x.asDict() for x in a.groupBy('fuente','sintetico').count().collect()], 'motivos':[x.asDict() for x in r.groupBy('motivo').count().collect()], 'archivos':data.inputFiles()}
                m['colecciones'][c]['bytes_parquet']=sum(f.stat().st_size for f in (root/'curated'/c).glob('part-*.parquet'))
                if c=='lecturas':m['colecciones'][c]['variables']=[x.asDict() for x in a.groupBy('variable','unidad','unidad_original','fuente','sintetico').count().collect()]
            finally:
                for frame in (a,r,d,data):frame.unpersist()
        if m['colecciones']['lecturas']['aceptados']<min_readings:raise ValueError('No se alcanzó mínimo de lecturas aceptadas')
        # Javier agrupa por variable/unidad/fuente, no por unidad_original.
        # Bloquea mezcla de condiciones conocidas dentro de la misma serie.
        original_units={}
        for row in m['colecciones']['lecturas']['variables']:
            if row['sintetico'] is False and row['unidad_original']:
                k=(row['variable'],row['unidad'],row['fuente'])
                original_units.setdefault(k,set()).add(row['unidad_original'])
        m['condiciones_originales_mixtas']=[{'variable':k[0],'unidad':k[1],'fuente':k[2],'originales':sorted(v)} for k,v in original_units.items() if len(v)>1]
        if m['condiciones_originales_mixtas']:raise ValueError('Condiciones originales mezcladas: revisar fuente antes de publicar')
        readings=s.read.parquet((root/'curated/lecturas').as_uri()).select('lectura_id').distinct()
        events=s.read.parquet((root/'curated/eventos').as_uri())
        m['eventos_referencia_fuera_snapshot']=events.where(F.col('lectura_id').isNotNull()).join(readings,'lectura_id','left_anti').count()
        if m['eventos_referencia_fuera_snapshot']:
            raise ValueError('Eventos con referencia de lectura fuera del snapshot')
        m['estado']='COMPLETADO'
    except Exception as e:
        m['estado']='FALLIDO';m['error_tipo']=type(e).__name__;raise
    finally:
        m['segundos']=time.perf_counter()-start
        (root/'calidad.json').write_text(json.dumps(m,ensure_ascii=False,indent=2),encoding='utf-8')
    return m

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--raw',required=True);p.add_argument('--extra',action='append',default=[]);p.add_argument('--salida',required=True);p.add_argument('--min-lecturas',type=int,default=0);p.add_argument('--master',default='local[2]');a=p.parse_args()
    s=session(a.master)
    try:print(json.dumps(run(s,a.raw,a.salida,a.extra,a.min_lecturas),ensure_ascii=False,indent=2))
    finally:s.stop()
if __name__=='__main__':main()
