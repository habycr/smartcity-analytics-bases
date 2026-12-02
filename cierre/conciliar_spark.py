"""Igualdad exhaustiva Spark de los cuatro curated Windows/Ubuntu e IDs únicos."""
import argparse
import json
from pathlib import Path
import time
from pyspark.sql import functions as F
from spark.etl import session

COLLECTIONS={'lecturas':'lectura_id','eventos':'evento_id','alertas':'alerta_id','incidentes':'incidente_id'}

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--etl',required=True,type=Path);p.add_argument('--windows',required=True,type=Path);p.add_argument('--salida',required=True,type=Path);p.add_argument('--master',default='local[2]');a=p.parse_args()
    if a.salida.exists():p.error('Salida debe ser nueva')
    s=session(a.master);result={'estado':'EN_PROCESO','comparacion':'EXCEPT ALL en ambos sentidos, todas las columnas y filas, sin igualdad binaria Parquet','colecciones':{}};start=time.perf_counter()
    try:
        for c,identity in COLLECTIONS.items():
            actual=s.read.parquet((a.etl/'curated'/c).resolve().as_uri());old=s.read.parquet((a.windows/'curated'/c).resolve().as_uri())
            if [(f.name,f.dataType) for f in actual.schema]!=[(f.name,f.dataType) for f in old.schema]:raise ValueError('Esquema distinto: '+c)
            count=actual.count();unique=actual.select(identity).distinct().count()
            if count!=unique:raise ValueError('Identificadores no únicos: '+c)
            if actual.exceptAll(old).limit(1).count() or old.exceptAll(actual).limit(1).count():raise ValueError('Contenido distinto: '+c)
            result['colecciones'][c]={'estado':'PASS','filas':count,'ids_unicos':unique,'ambas_diferencias_vacias':True,'esquema':actual.schema.jsonValue()}
            print(c,count,'PASS',flush=True)
        l=s.read.parquet((a.etl/'curated/lecturas').resolve().as_uri()).select('lectura_id')
        e=s.read.parquet((a.etl/'curated/eventos').resolve().as_uri())
        alerts=s.read.parquet((a.etl/'curated/alertas').resolve().as_uri())
        invalid_events=e.where(F.col('lectura_id').isNotNull()).join(l,'lectura_id','left_anti').count()
        invalid_alerts=alerts.where(F.col('evento_ref').isNotNull()).join(e.select(F.col('evento_id').alias('evento_ref')),'evento_ref','left_anti').count()
        if invalid_events or invalid_alerts:raise ValueError('Referencias fuera del snapshot')
        result.update(estado='PASS',eventos_sin_lectura=invalid_events,alertas_sin_evento=invalid_alerts)
    except Exception as exc:result.update(estado='FAIL',error=str(exc));raise
    finally:
        s.stop();result['segundos']=time.perf_counter()-start
        with a.salida.open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2)

if __name__=='__main__':main()
