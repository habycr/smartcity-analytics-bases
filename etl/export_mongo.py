"""Exportación MongoDB solo lectura, en JSONL normalizado con BSON original."""
import argparse, csv, hashlib, json, os, math
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from collections import Counter

COLLECTIONS = ('lecturas','eventos','alertas','incidentes')

def digest(path):
    with open(path,'rb') as f:
        return hashlib.file_digest(f,'sha256').hexdigest()

def dump(obj):
    return json.dumps(obj,ensure_ascii=False,allow_nan=False,sort_keys=True)

def text_number(v):
    from bson.decimal128 import Decimal128
    if isinstance(v,Decimal128): return format(v.to_decimal(),'f')
    if isinstance(v,Decimal): return format(v,'f')
    if type(v) is int: return str(v)
    if type(v) is float and math.isfinite(v): return repr(v)
    return None

def date_text(v):
    return v.astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00','Z') if isinstance(v,datetime) and v.tzinfo else None

def catalog(path):
    result={}
    if path:
        with open(path,encoding='utf-8-sig',newline='') as f:
            for r in csv.DictReader(f):
                z=r['id_ubicacion']; pair=(r['latitud'] or None,r['longitud'] or None)
                if z in result and result[z]!=pair: raise ValueError('Coordenadas contradictorias: '+z)
                result[z]=pair
    return result

def convert(doc, collection, coords):
    from bson import json_util, ObjectId
    # No inferir realidad por el nombre de la fuente.
    r={k:doc.get(k) for k in ('sensor_id','zona_id','tipo_sensor','variable','unidad','fuente','sintetico','categoria','severidad','estado','descripcion')}
    for k in list(r):
        if k=='sintetico': r[k]=r[k] if type(r[k]) is bool else None
        elif not isinstance(r[k],str): r[k]=None
    def ident(v):
        if isinstance(v,ObjectId): return 'objectid:'+str(v)
        if isinstance(v,str): return 'string:'+v
        if type(v) is int: return 'int:'+str(v)
        return None
    i=ident(doc.get('_id'))
    r['registro_id']=f'mongo:{collection}:{i}' if i else None
    ref=ident(doc.get('lectura_id')); r['lectura_id']='mongo:lecturas:'+ref if ref else None
    if collection=='lecturas': r['lectura_id']=r['registro_id']
    ref=ident(doc.get('evento_id'));r['evento_ref']='mongo:eventos:'+ref if ref else None
    r['fecha_utc']=date_text(doc.get('fecha_utc'))
    r['valor']=text_number(doc.get('valor')); r['umbral']=text_number(doc.get('umbral'))
    r['unidad_original']=(doc.get('procedencia') or {}).get('unidad_original') if isinstance(doc.get('procedencia'),dict) else None
    if not isinstance(r['unidad_original'],str): r['unidad_original']=None
    r['latitud'],r['longitud']=coords.get(r['zona_id'],(None,None))
    if r['latitud'] is None and r['longitud'] is None:
        r['latitud']=text_number(doc.get('latitud'));r['longitud']=text_number(doc.get('longitud'))
    r['coleccion']=collection
    r['bson_original']=json_util.dumps(doc, json_options=json_util.CANONICAL_JSON_OPTIONS,ensure_ascii=False)
    return r

def export(db, root, coords, limit=0):
    root=Path(root); root.mkdir(parents=True,exist_ok=False)
    if not set(COLLECTIONS)<=set(db.list_collection_names()): raise ValueError('Faltan colecciones; inicialice Sprint 1')
    before={c:db[c].count_documents({}) for c in COLLECTIONS}
    m={'estado':'EN_PROCESO','base':db.name,'fecha_utc':datetime.now(timezone.utc).isoformat(),'conteos_origen':before,'archivos':{},'conteo_lecturas_por_fuente':[],'limite_lecturas':limit,'aislamiento':'Lectura sin transacción; detener escritores. Conteos estables no prueban inmutabilidad.'}
    try:
        for c in COLLECTIONS:
            fuentes=Counter()
            p=root/(c+'.jsonl'); count=0
            with db[c].find({},batch_size=2000).sort('_id',1) as cursor, p.open('x',encoding='utf-8',newline='\n') as f:
                if c=='lecturas' and limit: cursor.limit(limit)
                for doc in cursor:
                    r=convert(doc,c,coords);f.write(dump(r)+'\n');count+=1
                    if c=='lecturas':fuentes[(r['fuente'],r['variable'],r['sintetico'])]+=1
            expected=min(limit,before[c]) if c=='lecturas' and limit else before[c]
            if count!=expected: raise ValueError('Conteo inconsistente: '+c)
            m['archivos'][p.name]={'filas':count,'bytes':p.stat().st_size,'sha256':digest(p)}
            if c=='lecturas':m['conteo_lecturas_por_fuente']=[{'fuente':k[0],'variable':k[1],'sintetico':k[2],'filas':v} for k,v in fuentes.items()]
        if before!={c:db[c].count_documents({}) for c in COLLECTIONS}: raise ValueError('Cambió el origen')
        m['estado']='COMPLETADO'
    except Exception:
        m['estado']='FALLIDO';raise
    finally: (root/'manifiesto.json').write_text(dump(m),encoding='utf-8')
    return m

def main():
    from dotenv import load_dotenv
    from pymongo import MongoClient
    load_dotenv();p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bd',default=os.getenv('SMARTCITY_DB'));p.add_argument('--salida',required=True);p.add_argument('--ubicaciones');p.add_argument('--limite',type=int,default=0)
    a=p.parse_args()
    if not a.bd or a.bd in ('admin','local','config') or a.limite<0:p.error('Base de negocio y límite >=0 requeridos')
    with MongoClient(os.getenv('SMARTCITY_MONGO_URI') or os.getenv('MONGO_URI') or 'mongodb://127.0.0.1:27017/',tz_aware=True,serverSelectionTimeoutMS=5000) as client:
        client.admin.command('ping');print(dump(export(client[a.bd],a.salida,catalog(a.ubicaciones),a.limite)))
if __name__=='__main__':main()
