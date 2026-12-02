"""Hive real desde adaptador y dispatcher contra controles Arrow multipart."""
import argparse
from dataclasses import replace
from datetime import datetime,timezone
import json
from pathlib import Path
from app.adapters import hive
from app.catalog import hive as SPECS
from app.config import Config
from app.contracts import Filters,State,NoCoverage
from app.services.queries import run
from hadoop.referencia import comparar
from collections import Counter,defaultdict
from decimal import Decimal,localcontext,ROUND_HALF_UP
import pyarrow.parquet as pq


def as_rows(rows):
    return [[str(v).lower() if type(v)is bool else str(v) for v in row.values()] for row in rows]


def all_references(root,filters):
    """Un escaneo por tabla para todos los filtros; solo guarda agregados.

    Evita decodificar el histórico decenas de veces. No reutiliza SQL Hive ni
    resultados del motor para construir las expectativas.
    """
    stores={name:dict(n=Counter(),d=Counter(),t=Counter(),ev=Counter(),sums=defaultdict(Decimal)) for name in filters}
    for table in ('lecturas','eventos'):
        columns=['sensor_id','zona_id','fuente','sintetico','fecha_utc']
        if table=='lecturas':columns+=['variable','tipo_sensor','unidad','valor']
        for path in sorted((root/'curated'/table).glob('part-*.parquet')):
            with pq.ParquetFile(path) as pf:
                for batch in pf.iter_batches(batch_size=8192,columns=columns):
                    for r in batch.to_pylist():
                        for name,f in filters.items():
                            if f.desde and r['fecha_utc']<f.desde or f.hasta and r['fecha_utc']>=f.hasta:continue
                            if f.zona and r['zona_id']!=f.zona or f.fuente and r['fuente']!=f.fuente:continue
                            if f.naturaleza and r['sintetico']!={'real':False,'sintetico':True,'desconocido':None}[f.naturaleza]:continue
                            a=stores[name]
                            if table=='eventos':a['ev'][(r['zona_id'],r['fuente'],r['sintetico'])]+=1;continue
                            if f.variable and r['variable']!=f.variable or f.tipo and r['tipo_sensor']!=f.tipo:continue
                            k=(r['sensor_id'],r['fuente'],r['sintetico']);a['n'][k]+=1
                            a['d'][(k[0],r['fecha_utc'].date().isoformat(),k[1],k[2])]+=1
                            if r['variable']=='temperatura':
                                key=(r['unidad'],r['fuente'],r['sintetico']);a['t'][key]+=1;a['sums'][key]+=r['valor']
    out={}
    def text(v):return str(v).lower() if type(v)is bool else str(v)
    def rows(counter,key):return [[*map(text,k),str(counter[k])] for k in sorted(counter,key=key)]
    for name,a in stores.items():
        n,d,t,ev=a['n'],a['d'],a['t'],a['ev'];rank=Counter();sources=defaultdict(set);nature=defaultdict(Counter)
        for (sensor,source,synthetic),v in n.items():rank[sensor]+=v;sources[sensor].add(source);nature[sensor][synthetic]+=v
        winner=min(rank,key=lambda k:(-rank[k],k)) if rank else None;h3=[]
        with localcontext() as ctx:
            ctx.prec=60
            for key in sorted(t):h3.append([*map(text,key),str(t[key]),format((a['sums'][key]/t[key]).quantize(Decimal('.0000000001'),rounding=ROUND_HALF_UP),'f')])
        out[name]={'H01':rows(n,lambda k:(-n[k],*k)),
                   'H02':[[winner,str(rank[winner]),str(len(sources[winner])),str(nature[winner][True]),str(nature[winner][False])]] if winner is not None else [],
                   'H03':h3,'H04':rows(ev,lambda k:(-ev[k],*k)),
                   'H05':rows(d,lambda k:(k[1],k[0],k[2],k[3]))}
    return out


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--etl',required=True,type=Path);p.add_argument('--salida',required=True,type=Path);a=p.parse_args()
    if a.salida.exists():p.error('Salida debe ser nueva')
    cfg=Config.load();cases=[]
    def case(name,fn):
        try:detail=fn();cases.append({'caso':name,'estado':'PASS','detalle':detail})
        except Exception as e:cases.append({'caso':name,'estado':'FAIL','error':str(e)})
        print(cases[-1]['estado'],name,flush=True)
    date=lambda v:datetime.fromisoformat(v).replace(tzinfo=timezone.utc)
    filters={
        'completo':Filters(),
        'real':Filters(naturaleza='real'),
        'noaa_intervalo':Filters(desde=date('2024-01-01'),hasta=date('2024-01-02'),zona='NOAA-72503014732',fuente='NOAA ISD Global Hourly',variable='temperatura',tipo='meteorologia',naturaleza='real'),
        'sim_intervalo':Filters(desde=date('2025-01-01'),hasta=date('2025-01-01T01:00:00'),zona='SIM-Z001',fuente='SIMULACION SmartCity v1',naturaleza='sintetico'),
        'vacio':Filters(zona='NO-EXISTE'),
        'naturaleza_desconocida':Filters(naturaleza='desconocido'),
    }
    quality=json.loads((a.etl/'calidad.json').read_text())
    if quality.get('estado')!='COMPLETADO':raise ValueError('ETL no completado')
    controls=all_references(a.etl,filters)
    if sum(int(r[-1]) for r in controls['completo']['H01'])!=quality['colecciones']['lecturas']['aceptados'] or sum(int(r[-1]) for r in controls['completo']['H04'])!=quality['colecciones']['eventos']['aceptados']:
        raise ValueError('Controles Arrow no concilian con población del ETL')
    for name,f in filters.items():
        for spec in SPECS:
            expected=controls[name][spec.id]
            def check(spec=spec,f=f,expected=expected):
                # El dispatcher ejecuta el adaptador real; no repetir la misma
                # consulta de volumen solo para comprobar dos capas de Python.
                result=run(spec,f,{'limit':10,'offset':0},cfg,'Conectado')
                if result.state not in (State.OK,State.EMPTY):raise AssertionError(str(result))
                comparar(as_rows(result.rows),expected[:10],spec.id)
                if result.metadata.get('motor_ejecucion')!='HiveServer2':raise AssertionError('No acredita Hive real')
                return {'grupos_control':len(expected),'filas_pagina':len(result.rows),'estado_ui':str(result.state)}
            case(name+'/'+spec.id,check)
            if name=='completo':
                def pagination(spec=spec,expected=expected):
                    left,_=hive.execute(spec,f,{'limit':5,'offset':0},cfg)
                    right,_=hive.execute(spec,f,{'limit':5,'offset':5},cfg)
                    comparar(as_rows(left+right),expected[:10],spec.id)
                    return {'izquierda':len(left),'derecha':len(right)}
                case('paginacion/'+spec.id,pagination)
    for limit,offset in [(0,0),(1001,0),(10,-1),(10,10001)]:
        def invalid(limit=limit,offset=offset):
            try:hive.execute(SPECS[0],Filters(),{'limit':limit,'offset':offset},cfg)
            except NoCoverage:return 'Rechazado antes de abrir conexión'
            raise AssertionError('Paginación inválida aceptada')
        case(f'invalido/{limit}/{offset}',invalid)
    def disconnected():
        result=run(SPECS[0],Filters(),{'limit':5},replace(cfg,hive_port=1,timeout=1),'Conectado')
        if result.state in (State.OK,State.EMPTY,State.HISTORICAL) or result.rows:raise AssertionError('Conexión errónea ocultada')
        return str(result.state)
    case('conexion_rechazada',disconnected)
    with a.salida.open('x') as f:json.dump({'casos':cases},f,indent=2,ensure_ascii=False)
    return int(any(c['estado']=='FAIL' for c in cases))

if __name__=='__main__':raise SystemExit(main())
