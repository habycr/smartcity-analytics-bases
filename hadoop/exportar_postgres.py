"""Exportación opcional de la vista de Dylan: CSV local o transacción PG solo lectura.

SMARTCITY_PG_DSN se obtiene del entorno; nunca se escribe en manifiestos/logs.
No crea vistas, roles, tablas ni modifica mediciones. No concatena motores.
"""
import argparse
import csv
from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import re

from hadoop.ingesta import crear_snapshot, canonico, sha256

COLUMNAS=('id_observacion','sensor_id','zona_id','tipo_sensor','variable','valor','unidad',
          'fecha_utc','fuente','sintetico','latitud','longitud')
CONSULTA='SELECT '+','.join(COLUMNAS)+' FROM public.vw_exportacion_hdfs ORDER BY id_observacion'


def mapear(fila):
    if set(fila)!=set(COLUMNAS):raise ValueError('Columnas distintas de vw_exportacion_hdfs')
    r=dict(fila);ident=r.pop('id_observacion')
    if type(ident) is int:ident=str(ident)  # psycopg BIGINT; nunca float/bool.
    if not isinstance(ident,str) or not re.fullmatch(r'-?(0|[1-9][0-9]*)',ident):
        raise ValueError('ID PostgreSQL debe ser representación BIGINT decimal exacta')
    if not -(2**63)<=int(ident)<2**63:raise ValueError('ID fuera de BIGINT')
    r['lectura_id']='postgres:public.medicion:bigint:'+ident
    for k in ('valor','latitud','longitud'):
        if isinstance(r[k],Decimal):r[k]=format(r[k],'f')
        if k!='valor' and r[k]=='':r[k]=None  # NULL del CSV COPY, documentado.
    fecha=r['fecha_utc']
    if isinstance(fecha,str):fecha=datetime.fromisoformat(fecha.replace('Z','+00:00'))
    if not isinstance(fecha,datetime) or fecha.tzinfo is None:raise ValueError('TIMESTAMPTZ requiere zona explícita')
    r['fecha_utc']=fecha.astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00','Z')
    if isinstance(r['sintetico'],str):
        if r['sintetico'] not in ('t','f','true','false',''):raise ValueError('Booleano CSV inválido')
        r['sintetico']={'t':True,'true':True,'f':False,'false':False,'':None}[r['sintetico']]
    return r


def desde_csv(ruta):
    with Path(ruta).open(newline='',encoding='utf-8') as f:
        lector=csv.DictReader(f)
        if lector.fieldnames!=list(COLUMNAS):raise ValueError('Cabecera COPY incompatible')
        for fila in lector:yield canonico(fila),mapear(fila)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--csv');p.add_argument('--salida',required=True);p.add_argument('--snapshot-id',required=True)
    a=p.parse_args()
    if a.csv:
        m=crear_snapshot(desde_csv(a.csv),iter(()),a.salida,a.snapshot_id,
             {'motor':'CSV vw_exportacion_hdfs','sha256_csv':sha256(a.csv)})
    else:
        import psycopg
        from psycopg.rows import dict_row
        if not os.environ.get('SMARTCITY_PG_DSN'):p.error('Falta SMARTCITY_PG_DSN; no se adivinan credenciales')
        with psycopg.connect(os.environ['SMARTCITY_PG_DSN'],row_factory=dict_row,connect_timeout=5,
            options='-c default_transaction_read_only=on -c statement_timeout=60000 -c lock_timeout=5000') as conn:
            conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
            conn.execute("SET LOCAL TIME ZONE 'UTC'")
            cuenta=conn.execute('SELECT count(*) n FROM public.vw_exportacion_hdfs').fetchone()['n']
            with conn.cursor(name='smartcity_hadoop_exportacion') as cur:
                cur.itersize=2000;cur.execute(CONSULTA)
                m=crear_snapshot(((canonico(r),mapear(r)) for r in cur),iter(()),a.salida,a.snapshot_id,
                    {'motor':'PostgreSQL','vista':'public.vw_exportacion_hdfs','conteo_origen':cuenta,
                     'aislamiento':'REPEATABLE READ, READ ONLY; sin DDL/DML'})
            if m['lecturas']['origen']!=cuenta:raise ValueError('Conteo exportado no coincide')
    print(json.dumps(m,ensure_ascii=False,indent=2))


if __name__=='__main__':main()
