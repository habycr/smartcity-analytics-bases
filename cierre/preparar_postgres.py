"""Carga EPA real del snapshot en un clúster PostgreSQL PRIVADO ya vacío.

Solo socket Unix explícito, propietario dedicado y tablas vacías; nunca conecta
la instancia compartida, no carga DEMO ni ejecuta reset/DDL destructivo.
"""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import subprocess
import time
import psycopg
import pyarrow.parquet as pq
from postgres.carga import stable_measurement_id

ROOT=Path(__file__).resolve().parents[1]
CATALOGS=('ubicacion','categoria_sensor','tipo_sensor','organismo_responsable','variable_medicion','sensor')

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--socket',required=True,type=Path);p.add_argument('--etl',required=True,type=Path);p.add_argument('--salida',required=True,type=Path);a=p.parse_args()
    if not a.socket.is_absolute() or not (a.socket/'data/PG_VERSION').is_file():p.error('Socket privado con directorio data requerido')
    if a.salida.exists():p.error('Evidencia debe ser nueva')
    dsn=f'host={a.socket} port=55442 user=cierre_owner dbname=postgres';start=time.perf_counter()
    result={'estado':'EN_PROCESO','origen':'Parquet EPA de Edward; catálogo CSV versionado; instancia privada, sin DEMO','catalogos':{}}
    try:
        with psycopg.connect(dsn) as conn:
            if conn.execute('SELECT current_user').fetchone()[0]!='cierre_owner':raise ValueError('Propietario incorrecto')
            for table in (*CATALOGS,'medicion'):
                if conn.execute('SELECT count(*) FROM public.'+table).fetchone()[0]:raise ValueError('Destino no vacío: '+table)
            for table in CATALOGS:
                path=ROOT/'postgres/datos_muestra'/f'{table}.csv'
                with path.open(encoding='utf-8',newline='') as f:
                    reader=csv.reader(f);columns=next(reader);n=0
                    with conn.cursor().copy('COPY public.'+table+' ('+','.join(columns)+') FROM STDIN') as cp:
                        for row in reader:cp.write_row(tuple(x if x!='' else None for x in row));n+=1
                result['catalogos'][table]={'filas':n,'sha256':hashlib.sha256(path.read_bytes()).hexdigest()}
            # COPY conserva IDs del catálogo; las secuencias IDENTITY no avanzan
            # automáticamente. Sin sincronizarlas, una inserción posterior puede
            # colisionar con el catálogo real aunque la carga haya terminado.
            for table, column in (('categoria_sensor','id_categoria'),
                                  ('organismo_responsable','id_organismo'),
                                  ('variable_medicion','id_variable')):
                conn.execute('SELECT setval(pg_get_serial_sequence(%s,%s), '
                             'GREATEST(COALESCE(max('+column+'),0),1), count(*)>0) '
                             'FROM public.'+table, ('public.'+table,column))
            n=0
            with conn.cursor().copy('COPY public.medicion(id_medicion,id_sensor,id_variable,fecha_utc,valor,fuente) FROM STDIN') as cp:
                for path in sorted((a.etl/'curated/lecturas').glob('part-*.parquet')):
                    with pq.ParquetFile(path) as pf:
                        for batch in pf.iter_batches(batch_size=8192,columns=['sensor_id','variable','fecha_utc','valor','fuente','sintetico']):
                            for r in batch.to_pylist():
                                if r['fuente']!='EPA AQS hourly 2025' or r['sintetico'] is not False:continue
                                code={'pm25':'88101','pm10':'81102'}[r['variable']]
                                identity=stable_measurement_id(r['sensor_id'],code,r['fecha_utc'])
                                cp.write_row((identity,r['sensor_id'],{'pm25':1,'pm10':2}[r['variable']],r['fecha_utc'],r['valor'],r['fuente']));n+=1
            if n!=2_000_000:raise ValueError('Se requieren exactamente dos millones EPA')
            result['mediciones']=n;conn.commit()
            for name in ('03_indices.sql','instalar_sprint2.sql','publicacion_spark/01_esquema.sql'):
                subprocess.run(['psql','-X','-v','ON_ERROR_STOP=1','--dbname',dsn,'-f',str(ROOT/'postgres'/name)],check=True,stdout=subprocess.DEVNULL)
            conn.execute('REFRESH MATERIALIZED VIEW public.mv_resumen_mediciones_diarias')
            conn.execute('REFRESH MATERIALIZED VIEW public.mv_indicadores_diarios')
            conn.execute('ANALYZE')
            conn.execute('CREATE ROLE cierre_lector LOGIN')
            conn.execute('GRANT SELECT ON ALL TABLES IN SCHEMA public TO cierre_lector')
            conn.execute('CREATE ROLE cierre_publicador LOGIN')
            conn.execute('GRANT USAGE ON SCHEMA dashboard_spark TO cierre_publicador')
            conn.execute('GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA dashboard_spark TO cierre_publicador')
            result['sin_referencia']=conn.execute('SELECT count(*) FROM public.medicion m LEFT JOIN public.sensor s ON s.id_sensor=m.id_sensor WHERE s.id_sensor IS NULL').fetchone()[0]
            if result['sin_referencia']:raise ValueError('Referencias sin catálogo')
            result['version']=conn.execute('SELECT version()').fetchone()[0]
            result['estado']='PASS'
    except Exception as e:result.update(estado='FAIL',error_tipo=type(e).__name__);raise
    finally:
        result['segundos']=time.perf_counter()-start
        with a.salida.open('x') as f:json.dump(result,f,indent=2,ensure_ascii=False)

if __name__=='__main__':main()
