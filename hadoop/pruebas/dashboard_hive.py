"""Aceptación real Hive → adaptador y despachador originales de Fabio.

Usa los dos snapshots existentes, sin DDL/DML. Los agregados completos se
comparan por Thrift; la navegación del adaptador conserva su límite de 10000.
Un servicio ausente genera FAIL, nunca una sustitución por mocks.
"""
import argparse
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import time

from app.adapters import hive
from app.catalog import hive as CATALOGO
from app.config import Config
from app.contracts import Filters, NoCoverage, State
from app.services.queries import run
from hadoop.cluster import Cluster, RAIZ
from hadoop.hive import parametros, sql_archivo, filas_tsv
from hadoop.referencia import referencia, comparar


def filas(rows):
    return [[str(v).lower() if type(v) is bool else str(v) for v in r.values()] for r in rows]


def control(raiz, q, filtros):
    naturaleza = {None: None, 'real': False, 'sintetico': True, 'desconocido': None}
    if filtros.naturaleza == 'desconocido':
        # El contrato curated actual rechaza nulos en sintetico.
        return []
    p = parametros(raiz.name,
                   filtros.desde.isoformat() if filtros.desde else None,
                   filtros.hasta.isoformat() if filtros.hasta else None,
                   filtros.zona, naturaleza[filtros.naturaleza])
    p.update(variable=filtros.variable, tipo_sensor=filtros.tipo, fuente=filtros.fuente)
    return referencia(raiz, q, p)


def probar(fixture, epa, salida, consultas=None):
    consultas_seleccionadas = tuple(s for s in CATALOGO if consultas is None or s.id in consultas)
    salida = Path(salida).resolve()
    if salida == RAIZ or RAIZ in salida.parents:
        raise ValueError('Evidencia fuera del repositorio')
    salida.mkdir(parents=True, exist_ok=False)
    casos = []
    def guardar():
        (salida/'resultados.json').write_text(json.dumps({'casos':casos}, indent=2, ensure_ascii=False, default=str))
    def caso(nombre, fn):
        t = time.perf_counter()
        try:
            detalle = fn()
            casos.append({'caso':nombre,'estado':'PASS','detalle':detalle,'segundos':time.perf_counter()-t})
        except Exception as exc:
            casos.append({'caso':nombre,'estado':'FAIL','error':repr(exc),'segundos':time.perf_counter()-t})
        guardar()
        print(casos[-1]['estado'], nombre, flush=True)
    def exigir(condicion, mensaje):
        if not condicion: raise AssertionError(mensaje)
    c = Cluster()
    config = Config(mode='Conectado', timeout=60, hive_host='127.0.0.1',
                    hive_query_dir=RAIZ/'hadoop/hive/dashboard')
    for raiz in (Path(fixture), Path(epa)):
        cfg = replace(config, hive_database='smartcity_'+raiz.name)
        def catalogo():
            with closing(hive._connect(cfg)) as conn, closing(conn.cursor()) as cur:
                cur.execute('SHOW TABLES')
                exigir({'lecturas','eventos'} <= {r[0] for r in cur.fetchall()}, 'Tablas ausentes')
                cur.execute('SET hive.variable.substitute')
                exigir('false' in str(cur.fetchall()).lower(), 'Sustitución activa')
                for tabla in ('lecturas','eventos'):
                    cur.execute('DESCRIBE FORMATTED '+tabla)
                    texto = str(cur.fetchall())
                    exigir('hdfs://' in texto and raiz.name in texto, 'Ubicación HDFS incorrecta')
            return {'base':cfg.hive_database,'hdfs':True,'sustitucion':False}
        caso(raiz.name+'/catalogo_hdfs', catalogo)
        for spec in consultas_seleccionadas:
            esperadas = control(raiz, spec.id, Filters())
            def original(spec=spec, esperadas=esperadas):
                texto = c.hive(sql_archivo(spec.id, parametros(raiz.name)))
                (salida/(raiz.name+'-'+spec.id+'-original.tsv')).write_text(texto)
                comparar(filas_tsv(texto), esperadas, spec.id)
                return {'grupos':len(esperadas),'control':'Arrow por lotes independiente'}
            caso(raiz.name+'/'+spec.id+'/cli_original', original)
            def completa(spec=spec, esperadas=esperadas):
                sql, bindings = hive._query(cfg, spec.id)
                valores = {k:None for k in bindings}
                valores.update(offset=0, limit=30000)
                with closing(hive._connect(cfg)) as conn, closing(conn.cursor()) as cur:
                    cur.execute(sql, valores)
                    rows = cur.fetchall()
                    if len(rows) >= 30000: raise ValueError('Control acotado insuficiente')
                    names = [r[0] for r in cur.description]
                    datos = [dict(zip(names,r,strict=True)) for r in rows]
                comparar(filas(datos), esperadas, spec.id)
                if spec.id == 'H03' and datos:
                    exigir(all(isinstance(r['temperatura_promedio'], Decimal) for r in datos), 'Decimal perdido')
                (salida/(raiz.name+'-'+spec.id+'-dashboard.json')).write_text(json.dumps(datos,default=str,ensure_ascii=False))
                return {'grupos':len(datos),'equivalencia_completa':True,'limite_control':30000}
            caso(raiz.name+'/'+spec.id+'/sql_thrift_completo', completa)
            def adaptador(spec=spec, esperadas=esperadas):
                rows, meta = hive.execute(spec, Filters(), {'limit':1000,'offset':0}, cfg)
                comparar(filas(rows), esperadas[:1000], spec.id)
                exigir(meta['motor_ejecucion']=='HiveServer2', 'Motor diferente')
                return {'grupos':len(rows),'limite_adaptador':1000}
            caso(raiz.name+'/'+spec.id+'/adaptador_original', adaptador)
            def despacho(spec=spec, esperadas=esperadas):
                result = run(spec, Filters(), {'limit':250,'offset':0}, cfg, 'Conectado')
                exigir(result.state == (State.OK if esperadas else State.EMPTY), str(result))
                comparar(filas(result.rows), esperadas[:250], spec.id)
                return {'estado':result.state,'filas':len(result.rows)}
            caso(raiz.name+'/'+spec.id+'/despachador_original', despacho)
            for offset in (1, 2, 10000):
                def pagina(offset=offset, spec=spec, esperadas=esperadas):
                    rows, _ = hive.execute(spec, Filters(), {'limit':2,'offset':offset}, cfg)
                    comparar(filas(rows), esperadas[offset:offset+2], spec.id)
                    return {'offset':offset,'filas':len(rows)}
                caso(raiz.name+'/'+spec.id+'/pagina_'+str(offset), pagina)
        # Cada filtro se compara contra la población de este snapshot.
        import pyarrow.parquet as pq
        primera = pq.ParquetFile(raiz/'curated/lecturas/datos.parquet').read_row_group(0).slice(0,1).to_pylist()[0]
        muestras = {
            'desde':Filters(desde=primera['fecha_utc']),
            'hasta':Filters(hasta=primera['fecha_utc']),
            'intervalo':Filters(desde=datetime(2025,1,1,tzinfo=timezone.utc),hasta=datetime(2025,1,2,tzinfo=timezone.utc)),
            'zona':Filters(zona=primera['zona_id']), 'fuente':Filters(fuente=primera['fuente']),
            'variable':Filters(variable=primera['variable']), 'tipo':Filters(tipo=primera['tipo_sensor']),
            'real':Filters(naturaleza='real'), 'sintetico':Filters(naturaleza='sintetico'),
            'desconocido':Filters(naturaleza='desconocido'),
            'combinados':Filters(zona=primera['zona_id'],variable=primera['variable'],tipo=primera['tipo_sensor'],
                                  fuente=primera['fuente'],naturaleza='sintetico' if primera['sintetico'] else 'real'),
            'vacio':Filters(zona='ZONA_INEXISTENTE_compat')}
        for etiqueta, filtros in muestras.items():
            for spec in consultas_seleccionadas:
                def filtrada(spec=spec, filtros=filtros):
                    efectivos = filtros.for_fields(hive.supported_filters(cfg,spec.id))
                    esperado = control(raiz, spec.id, efectivos)
                    result = run(spec,filtros,{'limit':250,'offset':0},cfg,'Conectado')
                    exigir(result.state == (State.OK if esperado else State.EMPTY), str(result))
                    comparar(filas(result.rows), esperado[:250], spec.id)
                    exigir(set(result.metadata['filtros_no_aplicables']) == filtros.active().keys()-efectivos.active().keys(), 'Filtros omitidos sin informar')
                    return {'estado':result.state,'filas':len(result.rows)}
                caso(raiz.name+'/'+spec.id+'/filtro_'+etiqueta, filtrada)
        for valor in ("x' OR 1=1 --", "x\\'; SELECT 1 --", 'µg/m³ 100% _ ;\n\t', '${hiveconf:hive.server2.authentication}', '${env:HOME}'):
            def especial(valor=valor):
                # Probar lo recibido por el servidor, además del resultado filtrado.
                with closing(hive._connect(cfg)) as conn, closing(conn.cursor()) as cur:
                    cur.execute('SELECT %(valor)s AS literal', {'valor':valor})
                    exigir(cur.fetchone() == (valor,), 'El literal cambió en PyHive/Hive')
                rows, _ = hive.execute(CATALOGO[0],Filters(zona=valor),{'limit':1,'offset':0},cfg)
                exigir(rows == [], 'Texto especial alteró el filtro')
                return {'literal_preservado':True}
            caso(raiz.name+'/literal_'+repr(valor), especial)
    for limite, offset in ((0,0),(1001,0),(1,-1),(1,10001)):
        def invalida(limite=limite,offset=offset):
            try: hive.execute(CATALOGO[0], Filters(), {'limit':limite,'offset':offset},config)
            except NoCoverage: return 'rechazo explícito'
            raise AssertionError('Paginación inválida aceptada')
        caso('paginacion_invalida_'+str((limite,offset)),invalida)
    for nombre, cfg in (('base_ausente',replace(config,hive_database='smartcity_compat_base_ausente')),
                        ('puerto_ausente',replace(config,hive_port=1,timeout=1))):
        def error(cfg=cfg):
            result = run(CATALOGO[0],Filters(),{'limit':1,'offset':0},cfg,'Conectado')
            exigir(result.state == State.ERROR and result.rows==[], 'Error sustituido o escondido')
            return result.message
        caso(nombre,error)
    guardar()
    return 1 if any(r['estado']=='FAIL' for r in casos) else 0


if __name__ == '__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--fixture',required=True);p.add_argument('--epa',required=True);p.add_argument('--salida',required=True)
    p.add_argument('--consultas',nargs='+',choices=[s.id for s in CATALOGO])
    a=p.parse_args();raise SystemExit(probar(a.fixture,a.epa,a.salida,a.consultas))
