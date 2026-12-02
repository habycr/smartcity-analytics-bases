"""Q01–Q10 reales contra valores independientes de Parquet/RAW recibidos.

Lecturas: un sensor y día UTC (muestra acotada sobre base de dos millones).
Eventos/alertas/incidentes: colecciones completas del RAW Mongo (10/10/3).
No atribuye a esta muestra una comparación exhaustiva de cada agregado global.
"""
import argparse
from collections import Counter
from datetime import timedelta,timezone
from decimal import Decimal,localcontext
import json
from pathlib import Path
from types import SimpleNamespace
import pyarrow.dataset as ds
from bson import json_util
from pymongo import MongoClient
from app.adapters.mongo import execute
from app.config import Config
from app.contracts import Filters


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--etl',required=True,type=Path);p.add_argument('--raw',required=True,type=Path);p.add_argument('--salida',required=True,type=Path);a=p.parse_args()
    if a.salida.exists():p.error('Salida debe ser nueva')
    cfg=Config.load();cases=[]
    with MongoClient(cfg.mongo_uri,tz_aware=True,serverSelectionTimeoutMS=5000) as client:
        sample=client[cfg.mongo_db].lecturas.find_one(sort=[('fecha_utc',1),('_id',1)])
    if not sample:raise ValueError('Mongo vacío')
    start=sample['fecha_utc'].replace(hour=0,minute=0,second=0,microsecond=0);end=start+timedelta(days=1)
    expression=(ds.field('sensor_id')==sample['sensor_id'])&(ds.field('fecha_utc')>=start)&(ds.field('fecha_utc')<end)&(ds.field('fuente')=='EPA AQS hourly 2025')
    selected=[]
    for batch in ds.dataset(a.etl/'curated/lecturas',format='parquet').scanner(filter=expression,batch_size=1024,use_threads=False).to_batches():
        selected.extend(batch.to_pylist())
        if len(selected)>10000:raise ValueError('Control de lecturas excede límite acotado')
    if not selected:raise ValueError('Día de control sin lecturas')
    selected.sort(key=lambda r:(r['fecha_utc'],r['lectura_id']))
    vals=[r['valor'] for r in selected]
    with localcontext() as ctx:ctx.prec=50;avg=sum(vals)/len(vals)
    nature={'fuente':'EPA AQS hourly 2025','sintetico':False,'naturaleza':'real'}
    common={'variable':sample['variable'],'unidad':sample['unidad'],'unidad_original':selected[0]['unidad_original'],**nature}
    stats={'promedio':avg,'cantidad':len(vals)}
    def reading(r,identity=False):
        out={k:r[k] for k in ('sensor_id','zona_id','tipo_sensor','variable','valor','unidad','fecha_utc','fuente','sintetico')};out['naturaleza']='real'
        if identity:out['_id']=r['lectura_id'].removeprefix('mongo:lecturas:string:')
        return out
    expected={
        'Q01':[reading(r) for r in selected[:10]],'Q02':[reading(r) for r in selected[:10]],
        'Q03':[common|{'minimo':min(vals),'maximo':max(vals),'cantidad':len(vals)}],
        'Q06':[common|{'zona_id':sample['zona_id']}|stats],
        'Q07':[common|{'tipo_sensor':sample['tipo_sensor']}|stats],
        'Q09':[common|{'zona_id':sample['zona_id'],'dia':start.date().isoformat()}|stats],
    }
    threshold=sorted(vals)[len(vals)//2]
    expected['Q10']=[reading(r,True) for r in selected if r['valor']>threshold][:10]
    auxiliary={}
    for name in ('eventos','alertas','incidentes'):
        docs=[]
        with (a.raw/(name+'.jsonl')).open(encoding='utf-8') as f:
            for line in f:
                docs.append(json_util.loads(json.loads(line)['bson_original'],json_options=json_util.JSONOptions(tz_aware=True)))
                if len(docs)>1000:raise ValueError('Colección auxiliar excede control acotado')
        auxiliary[name]=docs
    def nat(r):return {'fuente':r['fuente'],'sintetico':r['sintetico'],'naturaleza':'sintetico' if r['sintetico'] else 'real'}
    fields=('_id','sensor_id','zona_id','lectura_id','categoria','severidad','fecha_utc')
    expected['Q04']=[{k:r[k] for k in fields if k in r}|nat(r) for r in sorted(auxiliary['eventos'],key=lambda r:(r['fecha_utc'],str(r['_id']))) if r['severidad']=='critica'][:10]
    for q,coll,key,measure in [('Q05','alertas','zona_id','cantidad_alertas'),('Q08','incidentes','categoria','cantidad_incidentes')]:
        counts=Counter((r[key],r['fuente'],r['sintetico']) for r in auxiliary[coll])
        expected[q]=[{key:k[0],measure:counts[k],**nat({'fuente':k[1],'sintetico':k[2]})} for k in sorted(counts,key=lambda k:(-counts[k],*k))][:10]
    for i in range(1,11):
        q=f'Q{i:02}';f=Filters(desde=start,hasta=end,naturaleza='real') if q not in {'Q04','Q05','Q08'} else Filters()
        params={'limit':10,'offset':0}
        if q not in {'Q04','Q05','Q08'}:params.update(sensor_id=sample['sensor_id'],unidad=sample['unidad'])
        if q=='Q09':f=Filters(desde=start,hasta=end,naturaleza='real',variable=sample['variable'])
        if q=='Q10':params.update(valor_min=min(vals),valor_max=max(vals),umbral=threshold)
        try:
            actual,_=execute(SimpleNamespace(id=q),f,params,cfg);control=expected[q]
            if len(actual)!=len(control):raise ValueError('Número de filas distinto')
            for got,want in zip(actual,control):
                if set(got)!=set(want):raise ValueError('Columnas distintas')
                for k,v in want.items():
                    if isinstance(v,Decimal):
                        if not isinstance(got[k],Decimal) or abs(got[k]-v)>Decimal('1e-20'):raise ValueError('Decimal distinto: '+k)
                    elif got[k]!=v:raise ValueError('Valor/orden distinto: '+k)
            cases.append({'consulta':q,'estado':'PASS','filas':len(actual),'control':'Parquet por día/sensor o RAW Mongo completo para auxiliares'})
        except Exception as e:cases.append({'consulta':q,'estado':'FAIL','error':str(e)})
        print(cases[-1],flush=True)
    with a.salida.open('x') as f:json.dump({'casos':cases,'sensor_control':sample['sensor_id'],'lecturas_control':len(selected),'desde':start.isoformat(),'hasta_exclusivo':end.isoformat()},f,indent=2,ensure_ascii=False)
    return int(any(c['estado']=='FAIL' for c in cases))

if __name__=='__main__':raise SystemExit(main())
