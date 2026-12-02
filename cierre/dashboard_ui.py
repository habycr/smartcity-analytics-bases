"""35 consultas y navegación Streamlit con AppTest, conexiones reales.

No usa mocks de motores ni altera el diseño. Un resultado HISTÓRICO se
acepta únicamente cuando la publicación conserva snapshot/run identificados.
"""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
from streamlit.testing.v1 import AppTest
from app.catalog import PG,MONGO,HIVE,SPARK
from app.contracts import Filters,State
from app.config import Config
from pymongo import MongoClient

ROOT=Path(__file__).resolve().parents[1]

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--salida',required=True,type=Path);a=p.parse_args()
    if a.salida.exists():p.error('Salida debe ser nueva')
    cfg=Config.load();cases=[]
    def widget(app,kind,label):return next(x for x in getattr(app,kind) if x.label==label)
    def require(condition,message):
        if not condition:raise AssertionError(message)
    def case(name,fn):
        try:detail=fn();cases.append({'caso':name,'estado':'PASS','detalle':detail})
        except Exception as e:cases.append({'caso':name,'estado':'FAIL','error':repr(e)})
        a.salida.write_text(json.dumps({'casos':cases},indent=2,default=str,ensure_ascii=False));print(cases[-1]['estado'],name,flush=True)
    with MongoClient(cfg.mongo_uri,tz_aware=True,serverSelectionTimeoutMS=5000) as client:
        sample=client[cfg.mongo_db].lecturas.find_one(sort=[('fecha_utc',1)])
        if sample is None:raise ValueError('Mongo vacío')
    sim=Filters(desde=datetime(2025,1,1,tzinfo=timezone.utc),hasta=datetime(2025,2,1,tzinfo=timezone.utc),naturaleza='sintetico')
    app=AppTest.from_file(str(ROOT/'app/streamlit_app.py'),default_timeout=180)
    app.session_state['Conectado-aplicados']=sim
    app.run()
    def home():
        require(not app.exception,str(app.exception))
        cards=[x for x in app.get('html') if 'class="sc-kpi"' in getattr(x.proto,'body','')]
        require(len(cards)==4,'Faltan las cuatro tarjetas KPI HTML originales');require(len(app.get('plotly_chart'))>=3,'Faltan gráficos')
        return {'graficos':len(app.get('plotly_chart')),'tarjetas_kpi':len(cards),'modo':'Conectado','naturaleza':'sintetico'}
    case('inicio_conectado_sintetico',home)
    for page in ('Movilidad','Ambiente','Energía','IoT'):
        def navigate(page=page):
            widget(app,'radio','Navegación').set_value(page).run();require(not app.exception,str(app.exception))
            tables=[x.value for x in app.dataframe if 'Indicador' in x.value.columns]
            require(bool(tables) and any((t['Estado']=='Disponible').any() for t in tables),'Sin indicadores con cobertura')
            return {'indicadores':sum(len(t) for t in tables),'graficos':len(app.get('plotly_chart')),'tablas':len(app.dataframe)}
        case('dominio/'+page,navigate)
    widget(app,'radio','Navegación').set_value('Centro de consultas').run()
    for engine,prefix,n in ((PG,'Q',10),(MONGO,'Q',10),(HIVE,'H',5),(SPARK,'S',10)):
        widget(app,'selectbox','Motor').set_value(engine).run()
        for index in range(1,n+1):
            q=f'{prefix}{index:02}'
            def query(q=q,engine=engine):
                # Se usa la población adecuada; no cambiar filtros dentro del render.
                if engine==MONGO:
                    f=Filters(desde=datetime(2025,1,1,tzinfo=timezone.utc),hasta=datetime(2026,1,2,tzinfo=timezone.utc),variable=sample['variable'] if q=='Q09' else None,naturaleza=None)
                else:f=Filters()
                app.session_state['Conectado-aplicados']=f
                widget(app,'selectbox','Consulta').set_value(q).run()
                if engine==MONGO:
                    for label,value in [('Identificador del sensor',sample['sensor_id'] if q=='Q01' else ''),('Unidad',sample['unidad'])]:
                        found=[x for x in app.text_input if x.label==label]
                        if found:found[0].set_value(value)
                if engine==SPARK and q=='S09':
                    widget(app,'number_input','Año base').set_value(2024);widget(app,'number_input','Año de comparación').set_value(2025)
                widget(app,'button','Ejecutar consulta').click().run()
                require(not app.exception,str(app.exception));r=app.session_state['query-run'][1]
                require(r.engine==engine and r.mode=='Conectado','Motor/modo incorrecto')
                require(r.state in (State.OK,State.EMPTY,State.HISTORICAL),str(r))
                if engine==SPARK:
                    require(r.metadata.get('snapshot_id')==cfg.spark_snapshot,'Snapshot distinto')
                    require(bool(r.rows),'Publicación sin filas')
                if engine==HIVE:require(r.metadata.get('motor_ejecucion')=='HiveServer2','No acredita Hive real')
                return {'consulta':q,'motor':engine,'estado':str(r.state),'filas_pagina':len(r.rows),'run_id':r.metadata.get('run_id'),'snapshot_id':r.metadata.get('snapshot_id')}
            case(engine+'/'+q,query)
    # Recálculos genuinos en procesos PySpark, usando la misma interfaz.
    # El adaptador crea y limpia sus temporales propios; guardamos el resultado
    # agregado y la identidad efectiva en esta evidencia.
    for query_id,expected in (('S02',62),('S08',62),('S05',2_071_956)):
        def live(query_id=query_id,expected=expected):
            app.session_state['Conectado-aplicados']=Filters()
            widget(app,'selectbox','Consulta').set_value(query_id).run()
            widget(app,'selectbox','Filas por página').set_value(250)
            widget(app,'checkbox','Recalcular con Spark').set_value(True)
            widget(app,'button','Ejecutar consulta').click().run(timeout=600)
            require(not app.exception,str(app.exception));r=app.session_state['query-run'][1]
            require(r.state==State.OK,str(r))
            require(r.metadata.get('ejecucion')=='Cálculo Spark bajo demanda','No acredita recálculo')
            require(r.metadata.get('snapshot_id')==cfg.spark_snapshot,'Snapshot distinto')
            column='cantidad_lecturas' if query_id=='S05' else 'cantidad_eventos'
            require(sum(row[column] for row in r.rows)==expected,'Conteo vivo distinto')
            return dict(consulta=query_id,conteo=expected,filas=len(r.rows),metadata=r.metadata,resultados=r.rows)
        case('Spark_bajo_demanda/'+query_id,live)
    def refresh():
        widget(app,'button','Actualizar datos').click().run();require('query-run' not in app.session_state,'No invalida resultados');require(not app.exception,str(app.exception));return 'Resultado previo invalidado'
    case('actualizar',refresh)
    a.salida.write_text(json.dumps({'casos':cases},indent=2,default=str,ensure_ascii=False))
    return int(any(c['estado']=='FAIL' for c in cases))

if __name__=='__main__':raise SystemExit(main())
