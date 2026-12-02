"""Comprobación MongoDB de solo lectura con los adaptadores originales."""
import argparse
from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path

from pymongo import MongoClient
from app.adapters import mongo
from app.catalog import mongo as CATALOGO
from app.config import Config
from app.contracts import Filters, State
from app.services.queries import run


def probar(salida, base='smartcity_integracion'):
    config = Config(mode='Conectado', timeout=60, mongo_uri=os.getenv('SMARTCITY_MONGO_URI','mongodb://127.0.0.1:27017'), mongo_db=base)
    resultados=[]
    def caso(nombre, fn):
        try: detalle=fn(); resultados.append({'caso':nombre,'estado':'PASS','detalle':detalle})
        except Exception as exc: resultados.append({'caso':nombre,'estado':'FAIL','error':repr(exc)})
        print(resultados[-1]['estado'],nombre,flush=True)
    def exigir(b, mensaje):
        if not b: raise AssertionError(mensaje)
    with MongoClient(config.mongo_uri, serverSelectionTimeoutMS=5000, tz_aware=True) as c:
        exigir(base in c.list_database_names(), 'Base ausente')
        d=c[base];colecciones=d.list_collection_names()
        antes={n:d[n].count_documents({}) for n in colecciones}
        r=d.lecturas.find_one(sort=[('fecha_utc',1),('_id',1)])
        caso('salud',lambda:mongo.health(config))
        filtros=Filters(desde=datetime(2025,1,1,tzinfo=timezone.utc),hasta=datetime(2026,1,1,tzinfo=timezone.utc))
        for spec in CATALOGO:
            def consulta(spec=spec):
                f=Filters(**(vars(filtros)|{'variable':r['variable']})) if spec.id=='Q09' else filtros
                p={'limit':10,'offset':0,'sensor_id':r['sensor_id'],'unidad':r['unidad']}
                result=run(spec,f,p,config,'Conectado')
                exigir(result.state in (State.OK,State.EMPTY),str(result))
                for row in result.rows:
                    if 'fecha_utc' in row: exigir(row['fecha_utc'].utcoffset().total_seconds()==0,'Fecha no UTC')
                    exigir(row.get('naturaleza') in ('real','sintetico','desconocido'),'Naturaleza perdida')
                    if 'valor' in row: exigir(isinstance(row['valor'],Decimal),'Decimal128 perdido')
                    if 'fuente' in row: exigir(isinstance(row['fuente'],str),'Fuente perdida')
                return {'estado':result.state,'filas':len(result.rows),'motor':result.engine}
            caso(spec.id,consulta)
        def paginar():
            spec=CATALOGO[0];p={'limit':10,'offset':0,'sensor_id':r['sensor_id']}
            completo,_=mongo.execute(spec,filtros,p,config)
            izquierda,_=mongo.execute(spec,filtros,p|{'limit':5},config)
            derecha,_=mongo.execute(spec,filtros,p|{'limit':5,'offset':5},config)
            exigir(completo==izquierda+derecha,'Paginación inestable')
            exigir(completo==mongo.execute(spec,filtros,p,config)[0],'Repetición distinta')
            return {'filas':len(completo),'repetible':True}
        caso('paginacion_Q01',paginar)
        def limites():
            t=r['fecha_utc'];p={'sensor_id':r['sensor_id'],'limit':10,'offset':0}
            inicial,_=mongo.execute(CATALOGO[0],Filters(desde=t),p,config)
            final,_=mongo.execute(CATALOGO[0],Filters(hasta=t),p,config)
            exigir(bool(inicial) and inicial[0]['fecha_utc']==t,'Inicio no inclusivo')
            exigir(all(row['fecha_utc']<t for row in final),'Fin no exclusivo')
            return {'inicio':str(t),'incluido':True,'fin_excluido':True}
        caso('limites_UTC',limites)
        for naturaleza in ('real','sintetico','desconocido'):
            def naturaleza_filtrada(naturaleza=naturaleza):
                rows,_=mongo.execute(CATALOGO[0],Filters(naturaleza=naturaleza),
                                     {'sensor_id':r['sensor_id'],'limit':10,'offset':0},config)
                exigir(all(row['naturaleza']==naturaleza for row in rows),'Filtro naturaleza erróneo')
                return len(rows)
            caso('naturaleza_'+naturaleza,naturaleza_filtrada)
        despues={n:d[n].count_documents({}) for n in colecciones}
        caso('conteos_conservados',lambda:exigir(antes==despues,'Conteos modificados'))
    with Path(salida).open('x') as f:json.dump({'base':base,'colecciones':antes,'casos':resultados},f,indent=2,default=str,ensure_ascii=False)
    return int(any(r['estado']=='FAIL' for r in resultados))


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--salida',required=True);p.add_argument('--base',default='smartcity_integracion')
    a=p.parse_args();raise SystemExit(probar(a.salida,a.base))
