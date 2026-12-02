"""Controles independientes para Hive: lotes Parquet y agregados Decimal/Counter.

No ejecuta consultas Hive ni sustituye procesamiento del motor; solo compara
resultados sobre la misma entrada verificada, sin listas del dataset completo.
"""
from collections import Counter,defaultdict
from datetime import datetime, timezone
from decimal import Decimal,localcontext,ROUND_HALF_UP
import pyarrow.parquet as pq


def referencia(raiz,consulta,params):
    tabla='eventos' if consulta=='H04' else 'lecturas'
    cont=Counter();fuentes=defaultdict(set);naturaleza=defaultdict(Counter);sumas=defaultdict(Decimal)
    def fecha(x):return datetime.fromisoformat(x).replace(tzinfo=timezone.utc) if x else None
    d,h=fecha(params.get('desde')),fecha(params.get('hasta'))
    folder=raiz/'curated'/tabla
    parts=sorted(folder.glob('part-*.parquet'))
    single=folder/'datos.parquet'
    if single.exists() and parts:raise ValueError('Layout Parquet ambiguo: datos y partes')
    paths=parts or ([single] if single.is_file() else [])
    if not paths:raise ValueError('Sin archivos Parquet: '+str(folder))
    def lotes():
        for path in paths:
            with pq.ParquetFile(path) as parquet:
                yield from parquet.iter_batches(batch_size=4096)
    for lote in lotes():
        for r in lote.to_pylist():
            f=r['fecha_utc']
            if (d and f<d) or (h and f>=h):continue
            if params.get('zona_id') and r['zona_id']!=params['zona_id']:continue
            if params.get('sintetico') and str(r['sintetico']).lower()!=params['sintetico']:continue
            if any(params.get(k) is not None and r.get(k)!=params[k]
                   for k in ('variable','tipo_sensor','fuente')):continue
            if consulta=='H01':clave=(r['sensor_id'],r['fuente'],r['sintetico'])
            elif consulta=='H02':
                clave=r['sensor_id'];fuentes[clave].add(r['fuente']);naturaleza[clave][r['sintetico']]+=1
            elif consulta=='H03':
                if r['variable']!='temperatura':continue
                clave=(r['unidad'],r['fuente'],r['sintetico']);sumas[clave]+=r['valor']
            elif consulta=='H04':clave=(r['zona_id'],r['fuente'],r['sintetico'])
            else:clave=(r['sensor_id'],f.date().isoformat(),r['fuente'],r['sintetico'])
            cont[clave]+=1
    def texto(x):return str(x).lower() if type(x)is bool else str(x)
    if consulta=='H02':
        ganador=sorted(cont,key=lambda k:(-cont[k],k))[:1]
        return [[k,str(cont[k]),str(len(fuentes[k])),str(naturaleza[k][True]),str(naturaleza[k][False])] for k in ganador]
    if consulta=='H03':
        salida=[]
        with localcontext() as ctx:
            ctx.prec=60
            for k in sorted(cont):
                media=(sumas[k]/cont[k]).quantize(Decimal('.0000000001'),rounding=ROUND_HALF_UP)
                salida.append([*map(texto,k),str(cont[k]),format(media,'f')])
        return salida
    claves=sorted(cont,key=(lambda k:(-cont[k],*k)) if consulta in ('H01','H04') else (lambda k:(k[1],k[0],k[2],k[3])))
    return [[*map(texto,k),str(cont[k])] for k in claves]


def comparar(obtenido,esperado,consulta):
    if len(obtenido)!=len(esperado):raise ValueError(f'{consulta}: número de resultados distinto: {len(obtenido)} / {len(esperado)}')
    for a,b in zip(obtenido,esperado):
        if consulta=='H03':
            if a[:4]!=b[:4] or Decimal(a[4])!=Decimal(b[4]):raise ValueError(f'{consulta}: promedio/unidad/origen diferente')
        elif a!=b:raise ValueError(f'{consulta}: resultado/orden diferente: {a} / {b}')
