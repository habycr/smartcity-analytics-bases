"""Conteo EPA equivalente en cuatro motores con controles independientes Arrow.

Derivado del auxiliar de Edward; añade fallos por motor, versiones, planes,
calentamiento medido, TEMP PG opcional y variante Spark persistida separada.
No altera tablas de producción ni suma réplicas como observaciones.
"""
import argparse
from collections import Counter
from contextlib import closing
from datetime import datetime,timezone
import json
import os
from pathlib import Path
import platform
import statistics
import time
import pyarrow.parquet as pq
from app.config import Config
from app.adapters.hive import _connect

SOURCE='EPA AQS hourly 2025'
FIELDS=['lectura_id','sensor_id','zona_id','tipo_sensor','variable','valor','unidad','fecha_utc','fuente','sintetico']
SQL="SELECT sensor_id, COUNT(*) FROM {table} WHERE fuente = 'EPA AQS hourly 2025' AND sintetico = false GROUP BY sensor_id ORDER BY COUNT(*) DESC, sensor_id ASC"

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--etl',required=True,type=Path);p.add_argument('--salida',required=True,type=Path);p.add_argument('--master',default='local[2]');p.add_argument('--sin-postgres',action='store_true');a=p.parse_args()
    if a.salida.exists():p.error('Salida debe ser nueva')
    cfg=Config.load();parts=sorted((a.etl/'curated/lecturas').glob('part-*.parquet'))
    if not parts:raise ValueError('Sin Parquet')
    expected=Counter()
    for path in parts:
        with pq.ParquetFile(path) as pf:
            for batch in pf.iter_batches(batch_size=8192,columns=['sensor_id','fuente','sintetico']):
                for r in batch.to_pylist():
                    if r['fuente']==SOURCE and r['sintetico'] is False:expected[r['sensor_id']]+=1
    if sum(expected.values())!=2_000_000:raise ValueError('Se requieren exactamente dos millones EPA')
    ordered=sorted(expected.items(),key=lambda x:(-x[1],x[0]))
    report={'estado':'EN_PROCESO','fecha_utc':datetime.now(timezone.utc).isoformat(),'plataforma':platform.platform(),'cpu_logicas':os.cpu_count(),'master':a.master,'filas':sum(expected.values()),'grupos':len(expected),'motores':{},
        'metodo':'Tiempo cliente hasta recuperar agregados, una sesión por motor, 1 calentamiento y 3 repeticiones. PG TEMP sin índices; Mongo BSON indexado; Hive Parquet HDFS/MR local; Spark Parquet local. No incluye arranque, carga PG ni preparación Spark persistido; esas fases se miden por separado. Sin vaciar caches OS ni igualar almacenamiento.'}
    def measure(name,fn):
        times=[];warm=None
        for i in range(4):
            start=time.perf_counter();result=[(str(k),int(n)) for k,n in fn()];elapsed=time.perf_counter()-start
            if result!=ordered:raise ValueError(name+': población, conteos u orden diferentes')
            if i:times.append(elapsed)
            else:warm=elapsed
        report['motores'][name]={'estado':'PASS','segundos_calentamiento':warm,'segundos':times,'mediana':statistics.median(times),'filas':sum(n for k,n in ordered),'grupos':len(ordered)}
        print(name,json.dumps(report['motores'][name]),flush=True)
    def attempt(name,fn):
        try:fn()
        except Exception as e:
            report['motores'][name]={'estado':'FAIL','error_tipo':type(e).__name__,'error':str(e)[:500]};print(name,'FAIL',type(e).__name__,flush=True)
    try:
        def pg():
            import psycopg
            with psycopg.connect(cfg.pg_dsn,connect_timeout=5) as conn,conn.cursor() as cur:
                report['version_postgres']=conn.info.server_version
                cur.execute('CREATE TEMP TABLE bench_epa (lectura_id text,sensor_id text,zona_id text,tipo_sensor text,variable text,valor numeric(18,6),unidad text,fecha_utc timestamptz,fuente text,sintetico boolean)')
                start=time.perf_counter()
                with cur.copy('COPY bench_epa FROM STDIN') as copy:
                    for path in parts:
                        with pq.ParquetFile(path) as pf:
                            for batch in pf.iter_batches(batch_size=8192,columns=FIELDS):
                                for r in batch.to_pylist():
                                    if r['fuente']==SOURCE and r['sintetico'] is False:copy.write_row(tuple(r[k] for k in FIELDS))
                cur.execute('ANALYZE bench_epa');report['segundos_carga_pg_temporal']=time.perf_counter()-start
                cur.execute('SELECT count(*) FROM bench_epa')
                if cur.fetchone()[0]!=2_000_000:raise ValueError('PG TEMP incompleto')
                def query():cur.execute(SQL.format(table='bench_epa'));return cur.fetchall()
                measure('PostgreSQL_temporal',query)
                cur.execute('EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) '+SQL.format(table='bench_epa'));report['plan_pg']=[r[0] for r in cur.fetchall()]
                cur.execute("SELECT pg_total_relation_size('bench_epa')");report['bytes_pg_temporal']=cur.fetchone()[0]
        if a.sin_postgres or not cfg.pg_dsn:report['motores']['PostgreSQL_temporal']={'estado':'BLOCKED','causa':'Falta DSN autorizado con TEMP'}
        else:attempt('PostgreSQL_temporal',pg)
        def mongo():
            from pymongo import MongoClient
            with MongoClient(cfg.mongo_uri,serverSelectionTimeoutMS=5000) as c:
                report['version_mongo']=c.server_info()['version'];coll=c[cfg.mongo_db].lecturas
                report['indices_mongo']=list(coll.list_indexes())
                pipeline=[{'$match':{'fuente':SOURCE,'sintetico':False}},{'$group':{'_id':'$sensor_id','n':{'$sum':1}}},{'$sort':{'n':-1,'_id':1}}]
                def query():return [(r['_id'],r['n']) for r in coll.aggregate(pipeline,allowDiskUse=True)]
                measure('MongoDB',query)
                report['plan_mongo']=c[cfg.mongo_db].command('explain',{'aggregate':'lecturas','pipeline':pipeline,'cursor':{}},verbosity='executionStats')
        attempt('MongoDB',mongo)
        def hive():
            with closing(_connect(cfg)) as conn,closing(conn.cursor()) as cur:
                cur.execute('SELECT version()');report['version_hive']=cur.fetchone()[0]
                def query():cur.execute(SQL.format(table='lecturas'));return cur.fetchall()
                measure('Hive',query)
                cur.execute('EXPLAIN '+SQL.format(table='lecturas'));report['plan_hive']=[r[0] for r in cur.fetchall()]
        attempt('Hive',hive)
        def spark():
            from spark.etl import session
            from pyspark.sql import functions as F
            s=session(a.master)
            try:
                report['version_spark']=s.version;report['version_java']=s._jvm.java.lang.System.getProperty('java.version')
                df=s.read.parquet((a.etl/'curated/lecturas').resolve().as_uri()).where((F.col('fuente')==SOURCE)&(~F.col('sintetico'))).select('sensor_id')
                def agg(frame):return frame.groupBy('sensor_id').count().orderBy(F.desc('count'),F.asc('sensor_id'))
                def query(frame):return [(r.sensor_id,r['count']) for r in agg(frame).collect()]
                measure('Spark',lambda:query(df));report['plan_spark']=agg(df)._jdf.queryExecution().toString()
                start=time.perf_counter();df.persist();n=df.count();report['segundos_preparacion_spark_persistido']=time.perf_counter()-start
                if n!=2_000_000:raise ValueError('Spark persistido incompleto')
                try:measure('Spark_persistido',lambda:query(df))
                finally:df.unpersist()
                # Métricas reales del JVM; fuera de las ventanas cronometradas.
                report['config_spark']={'master':s.sparkContext.master,'shuffle_partitions':s.conf.get('spark.sql.shuffle.partitions'),'driver_memory':s.sparkContext.getConf().get('spark.driver.memory')}
                try:
                    from urllib.request import urlopen
                    keys=['stageId','attemptId','status','numTasks','executorRunTime','executorCpuTime','inputBytes','shuffleReadBytes','shuffleWriteBytes','memoryBytesSpilled','diskBytesSpilled','peakExecutionMemory']
                    url=s.sparkContext.uiWebUrl+'/api/v1/applications/'+s.sparkContext.applicationId+'/stages'
                    with urlopen(url,timeout=5) as response:stages=json.load(response)
                    report['metricas_spark']=[{k:stage.get(k) for k in keys} for stage in stages]
                    report['metricas_spark_estado']='PASS'
                except Exception as e:
                    report['metricas_spark_estado']='BLOCKED';report['metricas_spark_error']=type(e).__name__+': '+str(e)[:200]
            finally:s.stop()
        attempt('Spark',spark)
        report['bytes_parquet_lecturas']=sum(f.stat().st_size for f in parts)
        report['estado']='PASS' if all(m['estado']=='PASS' for m in report['motores'].values()) else 'PARCIAL'
    finally:
        with a.salida.open('x') as f:json.dump(report,f,indent=2,ensure_ascii=False,default=str)
    return int(any(m['estado']=='FAIL' for m in report['motores'].values()))

if __name__=='__main__':raise SystemExit(main())
