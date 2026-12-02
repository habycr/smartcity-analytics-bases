"""Prueba de humo Q01-Q10 sobre Mongo real, únicamente lectura."""
import argparse,json,os
from pathlib import Path
from datetime import timedelta
from types import SimpleNamespace
from dotenv import load_dotenv
from pymongo import MongoClient
from app.adapters import mongo
from app.contracts import Filters

def main():
    load_dotenv();p=argparse.ArgumentParser(description=__doc__);p.add_argument('--bd',required=True);p.add_argument('--salida',required=True);a=p.parse_args()
    if a.bd in ('admin','local','config'):p.error('Base de negocio requerida')
    uri=os.getenv('SMARTCITY_MONGO_URI') or os.getenv('MONGO_URI') or 'mongodb://127.0.0.1:27017/'
    config=SimpleNamespace(mongo_uri=uri,mongo_db=a.bd,timeout=60)
    result={'estado':'EN_PROCESO','base':a.bd,'consultas':{}}
    path=Path(a.salida);path.parent.mkdir(parents=True,exist_ok=True)
    with path.open('x',encoding='utf-8') as f:
        try:
            result['conexion']=mongo.health(config)
            with MongoClient(uri,tz_aware=True,serverSelectionTimeoutMS=5000) as client:
                db=client[a.bd];sample=db.lecturas.find_one({'sintetico':False}) or db.lecturas.find_one({})
                if not sample:raise ValueError('No hay lecturas')
                result['conteos']={c:db[c].count_documents({}) for c in ('lecturas','eventos','alertas','incidentes')}
            t=sample['fecha_utc'];period=Filters(desde=t-timedelta(days=1),hasta=t+timedelta(days=1),variable=sample['variable'])
            for i in range(1,11):
                q=f'Q{i:02}';params={'limit':20,'offset':0};filters=period if q in ('Q02','Q03','Q06','Q07','Q09','Q10') else Filters()
                if q=='Q01':params['sensor_id']=sample['sensor_id']
                if q=='Q09':params['unidad']=sample['unidad']
                rows,meta=mongo.execute(SimpleNamespace(id=q),filters,params,config)
                result['consultas'][q]={'estado':'PASS','filas_mostradas':len(rows),'coleccion':meta['coleccion'],'observacion':'0 filas puede ser resultado válido'}
            result['estado']='COMPLETADO'
        except Exception as e:result['estado']='FALLIDO';result['error_tipo']=type(e).__name__;raise
        finally:json.dump(result,f,ensure_ascii=False,indent=2)
    print(json.dumps(result,ensure_ascii=False,indent=2))
if __name__=='__main__':main()
