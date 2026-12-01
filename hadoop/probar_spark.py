"""Consumo HDFS real con Spark de Javier; ningún algoritmo Spark se modifica."""
import argparse
from collections import Counter
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from spark.consultas.S03 import evolucion_temporal
from spark.entrada import leer_lecturas
from spark.contrato import validar_lecturas
from spark.consultas.S01 import sensores_mas_informacion
from hadoop.ingesta import identificador
from hadoop.hive import parametros
from hadoop.referencia import referencia


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--snapshot',required=True)
    p.add_argument('--namenode',default='hdfs://127.0.0.1:8020');p.add_argument('--salida',required=True)
    p.add_argument('--con-s03',action='store_true',help='Validar también el agregado diario S03')
    a=p.parse_args();raiz=Path(a.snapshot);m=json.loads((raiz/'manifiesto.json').read_text())
    if not a.namenode.startswith('hdfs://'):raise ValueError('Se exige HDFS real')
    sid=identificador(m['snapshot_id']);ruta=a.namenode+'/smartcity/curated/mediciones/'+sid
    spark=SparkSession.builder.master('local[2]').appName('SmartCity-HDFS-S01').config(
        'spark.sql.session.timeZone','UTC').config('spark.driver.memory','512m').config(
        'spark.driver.host','127.0.0.1').config('spark.driver.bindAddress','127.0.0.1').config(
        'spark.hadoop.dfs.client.use.datanode.hostname','false').config('spark.sql.shuffle.partitions','2').getOrCreate()
    try:
        df=leer_lecturas(spark,ruta,'parquet');validar_lecturas(df)
        cantidad=df.count()
        if cantidad!=m['lecturas']['validos']:raise ValueError('Spark no leyó toda la población HDFS esperada')
        distintos=df.select('lectura_id').distinct().count()
        if distintos!=cantidad:raise ValueError('Identificadores duplicados en la entrada HDFS')
        procedencias=df.groupBy('fuente','sintetico').count()
        if procedencias.count()>100:raise ValueError('Demasiadas procedencias para este control')
        origenes=[r.asDict() for r in procedencias.toLocalIterator()]
        resultado=sensores_mas_informacion(df)
        if resultado.count()>10000:raise ValueError('Demasiados grupos para comparar en este control acotado')
        obtenido=[(r.sensor_id,r.cantidad_lecturas) for r in resultado.toLocalIterator()]
        control=Counter()
        for r in referencia(raiz,'H01',parametros(sid)):control[r[0]]+=int(r[-1])
        esperado=sorted(control.items(),key=lambda r:(-r[1],r[0]))
        if obtenido!=esperado:raise ValueError('S01 difiere del control independiente')
        reporte={'estado':'PASS','motor':'Apache Spark','version':spark.version,'entrada':ruta,
            'archivos_entrada':df.inputFiles(),'cantidad_leida':cantidad,'sensores':len(obtenido),
            'lecturas_S01':sum(r[1] for r in obtenido),'lectura_id_distintos':distintos,
            'procedencias':origenes,'primeros_sensores':obtenido[:5],
            'esquema':df.schema.jsonValue(),'limite':'Spark local[2]; almacenamiento HDFS real, sin clúster de ejecutores Spark'}
        if a.con_s03:
            diario=evolucion_temporal(df)
            grupos=diario.count()
            total=diario.agg(F.sum('cantidad_lecturas')).first()[0] or 0
            if total!=cantidad:raise ValueError('S03 no conserva los conteos HDFS')
            if diario.schema['valor_promedio'].dataType.simpleString()!='decimal(22,10)':
                raise ValueError('S03 perdió precisión decimal')
            reporte['S03']={'grupos':grupos,'lecturas':total,'promedio':'decimal(22,10)',
                            'UTC':spark.conf.get('spark.sql.session.timeZone')}
        if not all(f.startswith('hdfs://') for f in reporte['archivos_entrada']):raise ValueError('Entrada no está en HDFS')
    finally:spark.stop()
    with Path(a.salida).open('x') as f:json.dump(reporte,f,ensure_ascii=False,indent=2)
    print(json.dumps(reporte,ensure_ascii=False,indent=2))


if __name__=='__main__':main()
