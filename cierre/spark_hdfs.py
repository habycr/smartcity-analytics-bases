"""Lectura Spark real de curated HDFS; plan, archivos y conteos por fuente."""
import argparse
import json
from pathlib import Path
from pyspark.sql import functions as F
from spark.etl import session
from etl.hdfs import validate


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--snapshot-id',required=True);p.add_argument('--salida',required=True,type=Path);a=p.parse_args()
    sid=validate(a.snapshot_id)
    if a.salida.exists():p.error('Evidencia debe ser nueva')
    uri='hdfs://127.0.0.1:8020/smartcity/curated/mediciones/'+sid;s=session('local[2]');report=dict(estado='EN_PROCESO',entrada=uri)
    try:
        df=s.read.parquet(uri);files=df.inputFiles()
        if not files or not all(f.startswith('hdfs://') for f in files):raise ValueError('No demuestra lectura HDFS')
        actual={(r.fuente,r.sintetico):r['count'] for r in df.groupBy('fuente','sintetico').count().collect()}
        expected={('EPA AQS hourly 2025',False):2_000_000,('NOAA ISD Global Hourly',False):43156,('SIMULACION SmartCity v1',True):28800}
        if actual!=expected:raise ValueError('Población HDFS distinta')
        report.update(estado='PASS',version=s.version,archivos=files,filas=sum(actual.values()),fuentes=[dict(fuente=k[0],sintetico=k[1],filas=v) for k,v in sorted(actual.items())],esquema=df.schema.jsonValue(),plan=df._jdf.queryExecution().toString())
    except Exception as e:report.update(estado='FAIL',error=str(e));raise
    finally:
        s.stop()
        with a.salida.open('x') as f:json.dump(report,f,indent=2,ensure_ascii=False)

if __name__=='__main__':main()
