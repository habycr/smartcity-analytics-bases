"""Recupera CSV PostgreSQL de HDFS y verifica hashes, filas y referencias."""
import argparse
import csv
from decimal import Decimal
import json
from pathlib import Path
from etl.export_pg_hdfs import measure
from etl.hdfs import validate
from hadoop.cluster import Cluster


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--exportacion',required=True,type=Path);p.add_argument('--recuperado',required=True,type=Path);p.add_argument('--salida',required=True,type=Path);a=p.parse_args()
    if a.salida.exists() or a.recuperado.exists():p.error('Destinos deben ser nuevos')
    m=json.loads((a.exportacion/'manifiesto.json').read_text());sid=validate(m['snapshot_id'])
    if m['estado']!='COMPLETADO' or set(m['archivos'])!={'sensores.csv','mediciones.csv'}:raise ValueError('Exportación incompleta')
    a.recuperado.mkdir(parents=True,exist_ok=False);c=Cluster();report=dict(estado='EN_PROCESO',snapshot_id=sid,archivos={})
    try:
        for name,zone in [('sensores.csv','sensores'),('mediciones.csv','mediciones')]:
            expected=m['archivos'][name];remote=f'/smartcity/raw/{zone}/{sid}/{name}'
            if expected.get('ruta_hdfs')!=remote:raise ValueError('Ruta HDFS ajena al manifiesto')
            dst=a.recuperado/name;c.descargar(remote,dst);actual=measure(dst)
            if any(actual[k]!=expected[k] for k in ('bytes','sha256','filas','columnas')):raise ValueError('CSV recuperado distinto: '+name)
            report['archivos'][name]=actual
        with (a.recuperado/'sensores.csv').open(newline='') as f:sensors={r['id_sensor'] for r in csv.DictReader(f)}
        n=0;low=high=None
        with (a.recuperado/'mediciones.csv').open(newline='') as f:
            for row in csv.DictReader(f):
                if row['sensor_id'] not in sensors or row['fuente']!='EPA AQS hourly 2025' or row['sintetico']!='f':raise ValueError('Referencia/procedencia incorrecta')
                if not row['id_observacion'].startswith('-') or not Decimal(row['valor']).is_finite():raise ValueError('Identidad/decimal incorrectos')
                low=min(low,row['fecha_utc']) if low else row['fecha_utc'];high=max(high,row['fecha_utc']) if high else row['fecha_utc'];n+=1
        if n!=2_000_000 or len(sensors)!=1528:raise ValueError('Población PostgreSQL inesperada')
        report.update(estado='PASS',mediciones=n,sensores=len(sensors),referencias_invalidas=0,desde_UTC=low,hasta_UTC=high)
    except Exception as e:report.update(estado='FAIL',error=str(e));raise
    finally:
        with a.salida.open('x') as f:json.dump(report,f,indent=2,ensure_ascii=False)

if __name__=='__main__':main()
