"""Valida publicaciones Spark genuinas con el lector y despachador de Fabio."""
import argparse
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path
import shutil
import tempfile

from app.adapters import spark
from app.catalog import QUERIES, SPARK
from app.config import Config
from app.contracts import Filters, State
from app.services.queries import run


def probar(raiz, salida):
    raiz=Path(raiz).resolve()
    cfg=Config(mode='Demo', spark_demo_runs=raiz,spark_demo_approved=raiz/'aprobados.json',
               spark_runs=raiz,spark_approved=raiz/'aprobados.json')
    casos=[]
    def exigir(b,m):
        if not b: raise AssertionError(m)
    def caso(nombre, fn):
        try:detalle=fn();casos.append({'caso':nombre,'estado':'PASS','detalle':detalle})
        except Exception as exc:casos.append({'caso':nombre,'estado':'FAIL','error':repr(exc)})
        print(casos[-1]['estado'],nombre,flush=True)
    aprobados=json.loads((raiz/'aprobados.json').read_text())
    def contexto(q):
        m=json.loads((raiz/aprobados[q]/'manifiesto.json').read_text())
        valores={}
        for k,v in m['filtros'].items():
            if v is None:continue
            if k in ('desde','hasta'):v=datetime.fromisoformat(v.replace('Z','+00:00'))
            if k=='sintetico':k,v='naturaleza','sintetico' if v else 'real'
            valores[{'zona_id':'zona','tipo_sensor':'tipo'}.get(k,k)]=v
        return m, Filters(**valores), {'limit':250,'offset':0}|m['parametros']
    for q in aprobados:
        m,f,p=contexto(q);spec=QUERIES[(SPARK,q)]
        for modo in ('Demo','Conectado'):
            def lectura(q=q,m=m,f=f,p=p,spec=spec,modo=modo):
                r=run(spec,f,p,cfg,modo)
                exigir(r.state==State.OK,str(r))
                exigir(r.metadata['run_id']==aprobados[q] and r.metadata['snapshot_id']==m['snapshot_id'],'Identidad alterada')
                exigir(r.metadata['filas_publicadas']==m['cantidad_resultados'],'Conteo alterado')
                if q=='S10':
                    estados={x['consulta']:x['estado'] for x in r.rows}
                    exigir(estados['S02']==estados['S08']=='PENDIENTE','Pendientes ocultos')
                return {'consulta':q,'run_id':aprobados[q],'snapshot_id':m['snapshot_id'],'filas_publicadas':m['cantidad_resultados'],'estado':r.state}
            caso(q+'/'+modo,lectura)
    def historico():
        m,f,p=contexto('S01')
        r=run(QUERIES[(SPARK,'S01')],replace(f,zona='ZONA_OTRA'),p,cfg,'Conectado')
        exigir(r.state==State.HISTORICAL and r.metadata['run_id']==aprobados['S01'],'Publicación anterior confundida con actual')
        return r.message
    caso('filtros_diferentes_historico',historico)
    def fallback():
        m,f,p=contexto('S03');spec=QUERIES[(SPARK,'S03')]
        esperado=spark.read_run(raiz/aprobados['S03'],spec,f,p,'Demo')[0]
        with tempfile.TemporaryDirectory(prefix='smartcity-publicacion-control-') as temp:
            copia=Path(temp)/aprobados['S03'];shutil.copytree(raiz/aprobados['S03'],copia)
            shutil.rmtree(copia/'parquet')  # Solo nuestra copia efímera recién creada.
            rows,meta=spark.read_run(copia,spec,f,p,'Demo')
            exigir(meta['formato']=='JSONL' and rows==esperado,'Fallback JSONL diferente')
            exigir(all(isinstance(r['valor_promedio'],Decimal) for r in rows),'Decimal perdido')
            exigir(all(r['periodo_inicio'].utcoffset().total_seconds()==0 for r in rows),'UTC perdido')
            manifiesto=copia/'manifiesto.json'
            m['cantidad_resultados']+=1;manifiesto.write_text(json.dumps(m))
            try:spark.read_run(copia,spec,f,p,'Demo')
            except ValueError:return {'formato':'JSONL','conteo_alterado':'rechazado','decimal_utc':True}
            raise AssertionError('Conteo corrupto aceptado')
    caso('JSONL_decimal_UTC_y_rechazo_corrupcion',fallback)
    for q in ('S02','S08'):
        def pendiente(q=q):
            r=run(QUERIES[(SPARK,q)],Filters(),{'limit':10,'offset':0},cfg,'Conectado')
            exigir(r.state==State.PENDING and r.rows==[],'Consulta pendiente aparenta funcionar')
            return r.message
        caso(q+'_pendiente',pendiente)
    with Path(salida).open('x') as f:json.dump({'casos':casos},f,indent=2,ensure_ascii=False,default=str)
    return int(any(r['estado']=='FAIL' for r in casos))


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--publicaciones',required=True);p.add_argument('--salida',required=True)
    a=p.parse_args();raise SystemExit(probar(a.publicaciones,a.salida))
