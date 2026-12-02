"""Conciliación por lotes de ZIP EPA, Mongo y curated, sin reconstruir catálogos.

Reproduce selección de un millón válido por ZIP usando el catálogo versionado.
Compara identidades y atributos observacionales con huellas multiconjunto;
no atribuye geografía NOAA a EPA ni consume los ZIP completos en memoria.
"""
import argparse
from decimal import Decimal
import json
import os
from pathlib import Path
from bson.decimal128 import Decimal128
from pymongo import MongoClient
from mongo.carga import iterar_archivo,normalizar,cargar_catalogo,identificador
from cierre.validar_etl import fingerprint,rows

FIELDS=('lectura_id','sensor_id','zona_id','tipo_sensor','variable','valor','unidad','fecha_utc','fuente','sintetico')

def core(doc, mongo=False):
    d={k:doc[k] for k in FIELDS if k!='lectura_id'}
    d['lectura_id']=doc['_id'] if mongo else doc['lectura_id'].removeprefix('mongo:lecturas:string:')
    d['unidad_original']=(doc.get('procedencia') or {}).get('unidad_original') if mongo else doc.get('unidad_original')
    v=d['valor'];d['valor']=(v.to_decimal() if isinstance(v,Decimal128) else v).quantize(Decimal('.000001'))
    return d

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--fuentes',required=True,type=Path);p.add_argument('--etl',required=True,type=Path);p.add_argument('--base',default='smartcity_final_v1');p.add_argument('--salida',required=True,type=Path);a=p.parse_args()
    if a.salida.exists():p.error('Salida debe ser nueva')
    catalog=cargar_catalogo(Path(__file__).resolve().parents[1]/'postgres/datos_muestra/sensor.csv')
    result={'estado':'EN_PROCESO','seleccion':'primer millón de filas válidas cubiertas por catálogo por ZIP','limite':'Huellas SHA-256 multiconjunto probabilísticas, no reconstrucción de catálogos EPA'}
    try:
        def original():
            for file in ('hourly_88101_2025.zip','hourly_81102_2025.zip'):
                n=0
                for row in iterar_archivo(a.fuentes/file):
                    try:doc=normalizar(row)
                    except (ValueError,ArithmeticError):continue
                    if doc is None or catalog.get(doc['sensor_id'])!=doc['zona_id']:continue
                    doc['_id']=identificador(doc);yield core(doc,mongo=True);n+=1
                    if n==1_000_000:break
                if n!=1_000_000:raise ValueError('Fuente no alcanza millón: '+file)
        result['zip']=fingerprint(original())
        with MongoClient(os.environ['SMARTCITY_MONGO_URI'],tz_aware=True,serverSelectionTimeoutMS=5000) as client:
            col=client[a.base].lecturas
            with col.find({'fuente':'EPA AQS hourly 2025','sintetico':False},projection={k:1 for k in (*FIELDS,'_id','procedencia')},batch_size=8192) as cursor:
                result['mongo']=fingerprint(core(d,mongo=True) for d in cursor)
        result['curated']=fingerprint(core(d) for d in rows(a.etl/'curated/lecturas') if d['fuente']=='EPA AQS hourly 2025' and d['sintetico'] is False)
        if result['zip']!=result['mongo'] or result['zip']!=result['curated'] or result['zip']['filas']!=2_000_000:raise ValueError('Poblaciones EPA distintas')
        result['estado']='PASS'
    except Exception as e:result.update(estado='FAIL',error=str(e));raise
    finally:
        with a.salida.open('x') as f:json.dump(result,f,indent=2,ensure_ascii=False)

if __name__=='__main__':main()
