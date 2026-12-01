"""Adaptador estricto de intercambio; no sustituye el ETL común de Edward.

RAW íntegro, lotes acotados a 4096 filas, Decimal exacto, SQLite auxiliar para
duplicados sin acumular el dataset en RAM. Ninguna operación escribe en Mongo/PG.
"""
import argparse
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import time

import pyarrow as pa
import pyarrow.parquet as pq

LECTURAS = pa.schema([
    ('lectura_id',pa.string()),('sensor_id',pa.string()),('zona_id',pa.string()),
    ('tipo_sensor',pa.string()),('variable',pa.string()),('valor',pa.decimal128(18,6)),
    ('unidad',pa.string()),('fecha_utc',pa.timestamp('us',tz='UTC')),
    ('fuente',pa.string()),('sintetico',pa.bool_()),
    ('latitud',pa.decimal128(9,6)),('longitud',pa.decimal128(9,6))])
EVENTOS = pa.schema([
    ('evento_id',pa.string()),('sensor_id',pa.string()),('zona_id',pa.string()),
    ('categoria',pa.string()),('severidad',pa.string()),('fecha_utc',pa.timestamp('us',tz='UTC')),
    ('fuente',pa.string()),('sintetico',pa.bool_()),('lectura_id',pa.string())])
ID = re.compile(r'[a-z][a-z0-9_]{0,49}')
FECHA = re.compile(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z')
DECIMAL = re.compile(r'-?(?:0|[1-9][0-9]{0,11})(?:\.[0-9]{1,6})?')


def identificador(valor):
    if not isinstance(valor,str) or not ID.fullmatch(valor):
        raise ValueError('ID: letra minúscula inicial y hasta 50 letras/dígitos/_')
    return valor


def sha256(ruta):
    h=hashlib.sha256()
    with Path(ruta).open('rb') as f:
        for b in iter(lambda:f.read(1024*1024),b''): h.update(b)
    return h.hexdigest()


def normalizar(fila, tipo='lecturas'):
    esquema = LECTURAS if tipo=='lecturas' else EVENTOS
    opcionales = {'latitud','longitud'} if tipo=='lecturas' else {'lectura_id'}
    if not isinstance(fila,dict): raise ValueError('Se requiere objeto por fila')
    salida={}
    for c in esquema:
        v=fila.get(c.name)
        if v is None:
            if c.name in opcionales: salida[c.name]=None; continue
            raise ValueError('Nulo/ausente: '+c.name)
        if pa.types.is_string(c.type):
            if not isinstance(v,str) or not v.strip(): raise ValueError('Cadena inválida: '+c.name)
        elif pa.types.is_boolean(c.type):
            if type(v) is not bool: raise ValueError('Booleano requerido: '+c.name)
        elif pa.types.is_timestamp(c.type):
            if not isinstance(v,str) or not FECHA.fullmatch(v): raise ValueError('Fecha requiere UTC Z y microsegundos')
            v=datetime.fromisoformat(v.replace('Z','+00:00'))
        else:
            if not isinstance(v,str) or not DECIMAL.fullmatch(v): raise ValueError('Decimal exacto como texto, sin exponente/float')
            v=Decimal(v)
            limite=Decimal('1000000000000') if c.name=='valor' else Decimal('90' if c.name=='latitud' else '180')
            if abs(v)>=limite and (c.name=='valor' or abs(v)>limite): raise ValueError('Decimal fuera de rango: '+c.name)
        salida[c.name]=v
    return salida


def canonico(fila):
    def convertir(v):
        if isinstance(v,Decimal): return format(v,'f')
        if isinstance(v,datetime): return v.astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00','Z')
        raise TypeError('Tipo no serializable')
    return json.dumps(fila,default=convertir,ensure_ascii=False,sort_keys=True,allow_nan=False,separators=(',',':'))


def leer_jsonl(ruta):
    def unico(pares):
        obj={}
        for k,v in pares:
            if k in obj:raise ValueError('Campo JSON repetido')
            obj[k]=v
        return obj
    def constante_invalida(v):raise ValueError('Constante JSON no estándar')
    with Path(ruta).open(encoding='utf-8') as f:
        for linea in f:
            try:valor=json.loads(linea,object_pairs_hook=unico,parse_constant=constante_invalida)
            except ValueError:valor=None  # Se preserva RAW y se registra rechazo, nunca se omite.
            yield linea.rstrip('\n'),valor


def _escribir(filas, destino, tipo, permitir_repeticiones):
    esquema=LECTURAS if tipo=='lecturas' else EVENTOS
    ident='lectura_id' if tipo=='lecturas' else 'evento_id'
    raw=destino/'raw'/tipo; cur=destino/'curated'/tipo
    raw.mkdir(parents=True);cur.mkdir(parents=True)
    stats=Counter(origen=0,validos=0,rechazados=0,duplicados_id=0,repeticiones_naturales=0,
                  etiquetados_observados=0,sinteticos=0)
    fuentes=Counter();variables=Counter();lote=[]
    db=sqlite3.connect(destino/(tipo+'-control.sqlite'))
    db.execute('CREATE TABLE ids(id TEXT PRIMARY KEY)')
    db.execute('CREATE TABLE naturales(clave TEXT PRIMARY KEY)')
    try:
        with (raw/'datos.jsonl').open('x',encoding='utf-8') as archivo, \
             (raw/'rechazos.jsonl').open('x',encoding='utf-8') as errores, \
             pq.ParquetWriter(cur/'datos.parquet',esquema,compression='snappy',version='1.0') as writer:
            for texto,fila in filas:
                stats['origen']+=1;archivo.write(texto+'\n')
                try:
                    r=normalizar(fila,tipo)
                    try: db.execute('INSERT INTO ids VALUES (?)',(r[ident],))
                    except sqlite3.IntegrityError:
                        stats['duplicados_id']+=1
                        raise ValueError('ID repetido; no se deduplica')
                    claves=('sensor_id','zona_id','tipo_sensor','variable','unidad','fecha_utc','fuente','sintetico') if tipo=='lecturas' else (
                        'sensor_id','zona_id','categoria','severidad','fecha_utc','fuente','sintetico')
                    clave=canonico({k:r[k] for k in claves})
                    try: db.execute('INSERT INTO naturales VALUES (?)',(clave,))
                    except sqlite3.IntegrityError: stats['repeticiones_naturales']+=1
                    stats['validos']+=1;stats['sinteticos' if r['sintetico'] else 'etiquetados_observados']+=1
                    fuentes[r['fuente']]+=1
                    if tipo=='lecturas': variables[r['variable']]+=1
                    lote.append(r)
                    if len(lote)==4096:
                        writer.write_table(pa.Table.from_pylist(lote,schema=esquema));lote.clear()
                except (ValueError,TypeError,InvalidOperation) as exc:
                    stats['rechazados']+=1
                    errores.write(json.dumps({'fila':stats['origen'],'causa':str(exc)},ensure_ascii=False)+'\n')
            if lote: writer.write_table(pa.Table.from_pylist(lote,schema=esquema))
        db.commit()
    finally: db.close()
    return {**stats,'fuentes':dict(fuentes),'variables':dict(variables),
        'raw_sha256':sha256(raw/'datos.jsonl'),'raw_bytes':(raw/'datos.jsonl').stat().st_size,
        'parquet_sha256':sha256(cur/'datos.parquet'),'parquet_bytes':(cur/'datos.parquet').stat().st_size,
        'publicable':not stats['rechazados'] and (permitir_repeticiones or not stats['repeticiones_naturales'])}


def crear_snapshot(lecturas,eventos,destino,snapshot_id,origen,permitir_repeticiones=False):
    identificador(snapshot_id);destino=Path(destino).resolve()
    repo=Path(__file__).resolve().parent.parent
    if destino==repo or repo in destino.parents: raise ValueError('Dataset debe quedar fuera de Git')
    destino.mkdir(parents=True,exist_ok=False)
    t=time.perf_counter()
    m={'version':'smartcity.hadoop.entrada.v1','snapshot_id':snapshot_id,'origen':origen,
       'estado':'EN_PROCESO','propuesta':'Adaptador estricto; pendiente de acuerdo con Edward/Dylan',
       'politica':'Sin corrección, deduplicación ni concatenación entre motores',
       'repeticiones_naturales_aceptadas_explicitamente':permitir_repeticiones}
    ruta=destino/'manifiesto.json'
    ruta.write_text(json.dumps(m,indent=2,ensure_ascii=False))
    try:
        for tipo,filas in [('lecturas',lecturas),('eventos',eventos)]:
            m[tipo]=_escribir(filas,destino,tipo,permitir_repeticiones)
        if not all(m[t]['publicable'] for t in ('lecturas','eventos')):
            raise ValueError('Calidad rechazada; consultar RAW/rechazos y manifiesto')
        m['estado']='COMPLETADO'
    except Exception as exc:
        m['estado']='FALLIDO';m['error_tipo']=type(exc).__name__
        raise
    finally:
        m['segundos']=time.perf_counter()-t
        ruta.write_text(json.dumps(m,indent=2,ensure_ascii=False))
    return m


def filas_mongo(coleccion,tipo):
    from bson import ObjectId,json_util
    from bson.decimal128 import Decimal128
    base=coleccion.database.name
    for doc in coleccion.find({},batch_size=2000).sort('_id',1):
        identidad=doc['_id']
        if not isinstance(identidad,(str,ObjectId)): raise ValueError('Tipo de ID BSON sin mapeo')
        id_tipo='objectid' if isinstance(identidad,ObjectId) else 'string'
        r={c.name:doc.get(c.name) for c in (LECTURAS if tipo=='lecturas' else EVENTOS)}
        r['lectura_id' if tipo=='lecturas' else 'evento_id']=f'mongo:{base}.{coleccion.name}:{id_tipo}:{identidad}'
        if tipo=='lecturas':
            for campo in ('valor','latitud','longitud'):
                v=doc.get(campo)
                if isinstance(v,Decimal128):r[campo]=format(v.to_decimal(),'f')
                elif type(v) is int:r[campo]=str(v)
            # Los double no se convierten silenciosamente a Decimal.
        elif r.get('lectura_id') is not None:
            ref=r['lectura_id'];r['lectura_id']=f'mongo:{base}.lecturas:{"objectid" if isinstance(ref,ObjectId) else "string"}:{ref}'
        if isinstance(r.get('fecha_utc'),datetime):
            r['fecha_utc']=r['fecha_utc'].astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00','Z')
        yield json_util.dumps(doc,ensure_ascii=False,sort_keys=True),r


def main():
    import os
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--salida',required=True);p.add_argument('--snapshot-id',required=True)
    p.add_argument('--lecturas');p.add_argument('--eventos');p.add_argument('--mongo-base')
    p.add_argument('--permitir-repeticiones-naturales',action='store_true')
    a=p.parse_args()
    if a.mongo_base:
        from pymongo import MongoClient
        if a.mongo_base in ('admin','config','local'): p.error('Base de negocio requerida')
        # Solo find/count; no DDL/DML ni credenciales en metadatos.
        with MongoClient(os.environ.get('SMARTCITY_MONGO_URI','mongodb://127.0.0.1:27017'),tz_aware=True,
                         serverSelectionTimeoutMS=3000) as cliente:
            db=cliente[a.mongo_base]
            if not {'lecturas','eventos'}<=set(db.list_collection_names()):p.error('Faltan colecciones')
            antes={c:db[c].count_documents({}) for c in ('lecturas','eventos')}
            m=crear_snapshot(filas_mongo(db.lecturas,'lecturas'),filas_mongo(db.eventos,'eventos'),
                             a.salida,a.snapshot_id,{'motor':'MongoDB','base':a.mongo_base,'conteos_antes':antes},
                             a.permitir_repeticiones_naturales)
            despues={c:db[c].count_documents({}) for c in ('lecturas','eventos')}
            if antes!=despues:
                m['estado']='FALLIDO';m['error_tipo']='CambioConteosOrigen'
                (Path(a.salida)/'manifiesto.json').write_text(json.dumps(m,indent=2,ensure_ascii=False))
                raise ValueError('Conteos del origen cambiaron durante extracción')
            # Conteos iguales no prueban snapshot transaccional; se declara el límite.
            m['aislamiento']='Cursor por _id; conteos estables, sin transacción snapshot; requiere fuente sin escritores'
            (Path(a.salida)/'manifiesto.json').write_text(json.dumps(m,indent=2,ensure_ascii=False))
    else:
        if not a.lecturas or not a.eventos:p.error('Indique ambos archivos canónicos o --mongo-base')
        m=crear_snapshot(leer_jsonl(a.lecturas),leer_jsonl(a.eventos),a.salida,a.snapshot_id,
            {'motor':'archivos locales','lecturas_sha256':sha256(a.lecturas),'eventos_sha256':sha256(a.eventos)},
            a.permitir_repeticiones_naturales)
    print(json.dumps(m,ensure_ascii=False,indent=2))


if __name__=='__main__':main()
