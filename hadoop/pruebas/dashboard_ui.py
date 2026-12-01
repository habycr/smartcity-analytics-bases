"""Streamlit original con AppTest y motores reales. No cambia código de app/."""
import argparse
import json
import os
from pathlib import Path
from unittest.mock import patch

from streamlit.testing.v1 import AppTest
from app.catalog import HIVE, SPARK, PG, MONGO
from app.contracts import Filters, State
from hadoop.cluster import RAIZ


def probar(publicaciones, salida):
    salida=Path(salida);salida.mkdir(exist_ok=False,parents=True)
    casos=[]
    def guardar():
        (salida/'resultados.json').write_text(json.dumps({'casos':casos},indent=2,default=str,ensure_ascii=False))
    def exigir(b,m):
        if not b:raise AssertionError(m)
    def caso(nombre,fn):
        try:detalle=fn();casos.append({'caso':nombre,'estado':'PASS','detalle':detalle})
        except Exception as exc:casos.append({'caso':nombre,'estado':'FAIL','error':repr(exc)})
        guardar();print(casos[-1]['estado'],nombre,flush=True)
    def widget(app,tipo,label):return next(x for x in getattr(app,tipo) if x.label==label)
    base={
        'SMARTCITY_HIVE_HOST':'127.0.0.1','SMARTCITY_HIVE_QUERIES':str(RAIZ/'hadoop/hive/dashboard'),
        'SMARTCITY_TIMEOUT':'60','SMARTCITY_MONGO_URI':'mongodb://127.0.0.1:27017',
        'SMARTCITY_MONGO_DB':'smartcity_integracion','SMARTCITY_SPARK_RUNS':str(publicaciones),
        'SMARTCITY_SPARK_APPROVED':str(Path(publicaciones)/'aprobados.json'),
        'SMARTCITY_SPARK_DEMO_RUNS':str(publicaciones),
        'SMARTCITY_SPARK_DEMO_APPROVED':str(Path(publicaciones)/'aprobados.json')}
    for modo in ('demo','conectado'):
        for sid in (('fixture_hadoop_v1',) if modo=='demo' else ('fixture_hadoop_v1','epa_integracion_20261201')):
            with patch.dict(os.environ,base|{'SMARTCITY_MODE':modo,'SMARTCITY_HIVE_DB':'smartcity_'+sid}):
                app=AppTest.from_file(str(RAIZ/'app/streamlit_app.py'),default_timeout=120).run()
                def inicio():
                    exigir(not app.exception,str(app.exception))
                    return {'modo':modo,'sin_excepciones':True,'graficos':len(app.get('plotly_chart'))}
                caso(modo+'/'+sid+'/inicio',inicio)
                if modo=='demo':
                    for page in ('Movilidad','Ambiente','Energía','IoT'):
                        def navegar(page=page):
                            widget(app,'radio','Navegación').set_value(page).run()
                            exigir(not app.exception,str(app.exception))
                            return {'graficos':len(app.get('plotly_chart')),'tablas':len(app.dataframe)}
                        caso('demo/'+page,navegar)
                else:
                    app.session_state['Conectado-aplicados']=Filters(naturaleza='sintetico' if sid=='fixture_hadoop_v1' else 'real')
                widget(app,'radio','Navegación').set_value('Centro de consultas').run()
                motores=(SPARK,) if modo=='demo' else (HIVE,SPARK,PG,MONGO)
                for motor in motores:
                    widget(app,'selectbox','Motor').set_value(motor).run()
                    consultas=('S05','S10') if motor==SPARK else tuple(f'H{x:02}' for x in range(1,6)) if motor==HIVE else ('Q01',)
                    for q in consultas:
                        def consultar(q=q,motor=motor):
                            widget(app,'selectbox','Consulta').set_value(q).run()
                            if motor==MONGO:
                                widget(app,'text_input','Identificador del sensor').set_value('EPA-01-003-0010-88101-3')
                            widget(app,'button','Ejecutar consulta').click().run()
                            exigir(not app.exception,str(app.exception))
                            stored=app.session_state['query-run'];r=stored[1]
                            exigir(r.engine==motor and r.mode==modo.capitalize(),'Motor/modo incorrecto')
                            exigir(r.state in (State.OK,State.EMPTY,State.HISTORICAL),str(r))
                            if motor==HIVE:
                                exigir(r.metadata.get('motor_ejecucion')=='HiveServer2','Hive no real')
                                if q=='H03' and sid=='epa_integracion_20261201':exigir(r.state==State.EMPTY,'Temperatura EPA inventada')
                                if q=='H03' and sid=='fixture_hadoop_v1':exigir(len(r.rows)==2,'Temperatura fixture ausente')
                            return {'consulta':q,'motor':motor,'estado':r.state,'filas':len(r.rows)}
                        caso(modo+'/'+sid+'/'+motor+'/'+q,consultar)
                def actualizar():
                    widget(app,'button','Actualizar datos').click().run()
                    exigir(not app.exception,str(app.exception))
                    exigir('query-run' not in app.session_state,'Resultado no invalidado al actualizar')
                    return 'resultado previo invalidado'
                caso(modo+'/'+sid+'/actualizar',actualizar)
    guardar();return int(any(r['estado']=='FAIL' for r in casos))


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--publicaciones',type=Path,required=True);p.add_argument('--salida',required=True)
    a=p.parse_args();raise SystemExit(probar(a.publicaciones,a.salida))
