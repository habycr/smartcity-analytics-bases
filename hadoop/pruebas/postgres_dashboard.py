"""Aceptación PostgreSQL de lectura; exige una conexión local explícita."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path

import psycopg2
from psycopg2.extensions import parse_dsn
from app.adapters import postgres
from app.catalog import pg as CATALOGO
from app.config import Config
from app.contracts import Filters, State
from app.services.queries import run


def probar(salida):
    dsn=os.environ['SMARTCITY_PG_DSN'];destino=parse_dsn(dsn)
    if (not destino.get('host') or destino['host'] not in ('127.0.0.1','localhost','::1') and not destino['host'].startswith('/')
            or destino.get('hostaddr','127.0.0.1') not in ('127.0.0.1','::1')):
        raise ValueError('Esta prueba requiere PostgreSQL local explícito')
    cfg=Config(mode='Conectado',timeout=30,pg_dsn=dsn);casos=[]
    def exigir(b,m):
        if not b:raise AssertionError(m)
    def caso(nombre,fn):
        try:detalle=fn();casos.append({'caso':nombre,'estado':'PASS','detalle':detalle})
        except Exception as exc:casos.append({'caso':nombre,'estado':'FAIL','error':repr(exc)})
        print(casos[-1]['estado'],nombre,flush=True)
    caso('salud_esquema_Q01_Q10',lambda:postgres.health(cfg))
    for spec in CATALOGO:
        def consultar(spec=spec):
            r=run(spec,Filters(),{'limit':20,'offset':0},cfg,'Conectado')
            exigir(r.state in (State.OK,State.EMPTY),str(r))
            return {'estado':r.state,'filas':len(r.rows),'columnas':r.columns}
        caso(spec.id,consultar)
    def rol():
        with closing(psycopg2.connect(dsn)) as conn, conn.cursor() as cur:
            cur.execute("SELECT has_table_privilege(current_user,'public.medicion','INSERT'), has_table_privilege(current_user,'public.medicion','UPDATE'), has_table_privilege(current_user,'public.medicion','DELETE')")
            exigir(cur.fetchone()==(False,False,False),'Rol permite modificar mediciones')
        return 'INSERT/UPDATE/DELETE no concedidos'
    caso('rol_lectura',rol)
    def observaciones():
        with postgres._reader(cfg) as cur:
            cur.execute('SELECT sensor_id,zona_id,fecha_utc,valor,fuente,sintetico FROM public.vw_exportacion_hdfs ORDER BY id_observacion LIMIT 1')
            row=cur.fetchone()
            exigir(row is not None and isinstance(row[0],str) and isinstance(row[1],str),'Identificadores alterados')
            exigir(isinstance(row[3],Decimal) and row[2].utcoffset().total_seconds()==0,'Decimal/UTC incompatible')
            cur.execute('SHOW transaction_read_only');exigir(cur.fetchone()==('on',),'Transacción no es de lectura')
            return {'sensor':row[0],'zona':row[1],'fecha_utc':row[2],'valor':row[3],'fuente':row[4],'sintetico':row[5]}
    caso('contrato_observaciones_y_transaccion_lectura',observaciones)
    def filtro():
        f=Filters(desde=datetime(2025,1,1,tzinfo=timezone.utc),hasta=datetime(2026,1,1,tzinfo=timezone.utc))
        r=run(CATALOGO[9],f,{'limit':20,'offset':0},cfg,'Conectado')
        exigir(r.state in (State.OK,State.EMPTY),str(r))
        exigir(all(x['primera_medicion'] is None or x['primera_medicion']>=f.desde and x['ultima_medicion']<f.hasta for x in r.rows),'Límites temporales incorrectos')
        return {'filas':len(r.rows),'UTC':True}
    caso('Q10_limites_UTC',filtro)
    with Path(salida).open('x') as f:json.dump({'casos':casos,'poblacion':'instancia local explícita; no compara con EPA'},f,default=str,indent=2,ensure_ascii=False)
    return int(any(r['estado']=='FAIL' for r in casos))


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--salida',required=True)
    raise SystemExit(probar(p.parse_args().salida))
