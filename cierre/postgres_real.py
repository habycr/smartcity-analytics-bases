"""Controles PostgreSQL real contra catálogo CSV y Parquet EPA independientes.

Lee observaciones por lotes y compara huellas multiconjunto; materializa únicamente
catálogos y agregados por sensor, nunca dos millones de filas Python a la vez.
Requiere el lector privado de cierre y no ejecuta escrituras.
"""
import argparse
from collections import Counter
from contextlib import closing
import csv
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import psycopg2
import pyarrow.parquet as pq
from app.adapters import postgres
from app.catalog import pg as CATALOG
from app.config import Config
from app.contracts import Filters
from cierre.validar_etl import fingerprint
from postgres.carga import stable_measurement_id

ROOT=Path(__file__).resolve().parents[1]

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--etl',required=True,type=Path);p.add_argument('--salida',required=True,type=Path);a=p.parse_args()
    if a.salida.exists():p.error('La evidencia debe ser nueva')
    cfg=Config(mode='Conectado',timeout=120,pg_dsn=os.environ['SMARTCITY_PG_DSN'])
    cases=[]
    def case(name,fn):
        try:detail=fn();cases.append(dict(caso=name,estado='PASS',detalle=detail))
        except Exception as e:cases.append(dict(caso=name,estado='FAIL',error=str(e)))
        a.salida.write_text(json.dumps(dict(casos=cases),default=str,indent=2,ensure_ascii=False));print(cases[-1]['estado'],name,flush=True)
    def require(b,m):
        if not b:raise AssertionError(m)
    def csvrows(name):
        with (ROOT/'postgres/datos_muestra'/f'{name}.csv').open() as f:return list(csv.DictReader(f))
    sensors=csvrows('sensor');zones=csvrows('ubicacion');orgs=csvrows('organismo_responsable');counts=Counter();extremes={}
    start=datetime(2025,1,1,tzinfo=timezone.utc);end=datetime(2026,1,1,tzinfo=timezone.utc)
    yearcounts=Counter();yearextremes={}
    day=datetime(2025,1,2,tzinfo=timezone.utc);daycounts=Counter();dayextremes={}
    def observe(counter,bounds,sid,t):
        counter[sid]+=1
        lo,hi=bounds.get(sid,(t,t));bounds[sid]=(min(lo,t),max(hi,t))
    def source():
        for file in sorted((a.etl/'curated/lecturas').glob('part-*.parquet')):
            with pq.ParquetFile(file) as pf:
                for batch in pf.iter_batches(batch_size=8192,columns=['sensor_id','variable','fecha_utc','valor','fuente','sintetico']):
                    for r in batch.to_pylist():
                        if r['fuente']!='EPA AQS hourly 2025' or r['sintetico'] is not False:continue
                        sid,t=r['sensor_id'],r['fecha_utc'];observe(counts,extremes,sid,t)
                        if start<=t<end:observe(yearcounts,yearextremes,sid,t)
                        if start<=t<day:observe(daycounts,dayextremes,sid,t)
                        code={'pm25':'88101','pm10':'81102'}[r['variable']]
                        yield dict(id=stable_measurement_id(sid,code,t),sensor=sid,variable={'pm25':1,'pm10':2}[r['variable']],fecha=t,valor=r['valor'],fuente=r['fuente'])
    expected=fingerprint(source())
    def population():
        with closing(psycopg2.connect(cfg.pg_dsn)) as conn:
            conn.set_session(readonly=True)
            with conn.cursor(name='epa_por_lotes') as cur:
                cur.itersize=8192;cur.execute('SELECT id_medicion,id_sensor,id_variable,fecha_utc,valor,fuente FROM public.medicion')
                actual=fingerprint(dict(zip(('id','sensor','variable','fecha','valor','fuente'),r)) for r in cur)
        require(expected['filas']==2_000_000 and actual==expected,'PostgreSQL difiere de los dos millones EPA curated')
        return actual
    case('EPA_2000000_contenido_decimal_UTC_BIGINT',population)
    for filtered,selected in [('completo',Filters()),('zona',Filters(zona=sensors[0]['id_ubicacion'])),('zona_vacia',Filters(zona='CIERRE-ZONA-INEXISTENTE'))]:
        ss=[s for s in sensors if selected.zona is None or s['id_ubicacion']==selected.zona]
        zs=[z for z in zones if selected.zona is None or z['id_ubicacion']==selected.zona]
        zcount=Counter(s['id_ubicacion'] for s in ss);states=Counter(s['estado'] for s in ss);otypes=Counter(s['tipo_sensor'] for s in ss);oc=Counter(s['id_organismo'] for s in ss)
        expected_rows={
            'Q01':[dict(tipo_sensor=k,cantidad_sensores=v) for k,v in sorted(otypes.items())],
            'Q02':[dict(id_ubicacion=z['id_ubicacion'],nombre_zona=z['nombre_zona'],cantidad_sensores=zcount[z['id_ubicacion']]) for z in sorted(zs,key=lambda z:z['id_ubicacion'])],
            'Q03':[dict(estado=k,cantidad_sensores=states[k]) for k in ('activo','inactivo')],
            'Q04':sorted([dict(id_organismo=int(o['id_organismo']),organismo=o['nombre'],cantidad_sensores=oc[o['id_organismo']]) for o in orgs],key=lambda r:(-r['cantidad_sensores'],r['organismo'],r['id_organismo'])),
            'Q05':sorted([dict(id_ubicacion=z['id_ubicacion'],nombre_zona=z['nombre_zona'],distrito=z['distrito'],cantidad_sensores=zcount[z['id_ubicacion']]) for z in zones if zcount[z['id_ubicacion']]],key=lambda r:(-r['cantidad_sensores'],r['id_ubicacion'])),
            'Q06':[dict(anio_instalacion=k,cantidad_sensores=v) for k,v in sorted(Counter(int(s['fecha_instalacion'][:4]) for s in ss if s['fecha_instalacion']).items())],
            'Q07':[dict(id_sensor=s['id_sensor'],nombre=s['nombre'],tipo_sensor=s['tipo_sensor'],estado=s['estado']) for s in sorted(ss,key=lambda s:s['id_sensor']) if not counts[s['id_sensor']]],
            'Q08':sorted([dict(id_ubicacion=z['id_ubicacion'],nombre_zona=z['nombre_zona'],cantidad_sensores=zcount[z['id_ubicacion']]) for z in zs if zcount[z['id_ubicacion']]],key=lambda r:(-r['cantidad_sensores'],r['id_ubicacion'])),
            'Q09':[dict(id_ubicacion=z['id_ubicacion'],nombre_zona=z['nombre_zona'],distrito=z['distrito'],cantidad_sensores=zcount[z['id_ubicacion']],sensores_activos=sum(s['estado']=='activo' and s['id_ubicacion']==z['id_ubicacion'] for s in ss),sensores_inactivos=sum(s['estado']=='inactivo' and s['id_ubicacion']==z['id_ubicacion'] for s in ss)) for z in sorted(zs,key=lambda z:z['id_ubicacion']) if any(s['estado']=='inactivo' and s['id_ubicacion']==z['id_ubicacion'] for s in ss)],
            'Q10':sorted([dict(id_sensor=s['id_sensor'],nombre_sensor=s['nombre'],id_ubicacion=s['id_ubicacion'],cantidad_mediciones=yearcounts[s['id_sensor']],primera_medicion=yearextremes.get(s['id_sensor'],(None,None))[0],ultima_medicion=yearextremes.get(s['id_sensor'],(None,None))[1]) for s in ss],key=lambda r:(-r['cantidad_mediciones'],r['id_sensor']))}
        for spec in CATALOG[:10]:
            def check(spec=spec):
                rows,_=postgres.execute(spec,selected,dict(limit=20,offset=0),cfg)
                require(rows==expected_rows[spec.id][:20],'Diferencia de contenido/orden en '+spec.id)
                return dict(filas=len(rows),control='CSV catálogo y agregados Arrow EPA independientes')
            case(filtered+'/'+spec.id,check)
    def boundary():
        f=Filters(desde=datetime(2025,1,1,tzinfo=timezone.utc),hasta=day)
        rows,_=postgres.execute(CATALOG[9],f,dict(limit=20,offset=0),cfg)
        exp=sorted([dict(id_sensor=s['id_sensor'],nombre_sensor=s['nombre'],id_ubicacion=s['id_ubicacion'],cantidad_mediciones=daycounts[s['id_sensor']],primera_medicion=dayextremes.get(s['id_sensor'],(None,None))[0],ultima_medicion=dayextremes.get(s['id_sensor'],(None,None))[1]) for s in sensors],key=lambda r:(-r['cantidad_mediciones'],r['id_sensor']))[:20]
        require(rows==exp,'Q10 no respeta [desde,hasta)')
        return dict(filas=len(rows),hasta_exclusivo=day)
    case('Q10_limite_primer_dia_EPA',boundary)
    return int(any(c['estado']=='FAIL' for c in cases))

if __name__=='__main__':raise SystemExit(main())
