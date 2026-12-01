"""DDL y consultas Hive reales. Sustituciones de parámetros estrictamente validadas."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re

from hadoop.cluster import Cluster, RAIZ
from hadoop.ingesta import identificador


def parametros(snapshot_id,desde=None,hasta=None,zona_id=None,sintetico=None):
    identificador(snapshot_id)
    def fecha(v):
        if v is None:return ''
        d=datetime.fromisoformat(v.replace('Z','+00:00'))
        if d.tzinfo is None:raise ValueError('Fecha sin zona UTC/offset explícito')
        return d.astimezone(timezone.utc).strftime('%Y-%m-%d %H:%M:%S.%f')
    d,h=fecha(desde),fecha(hasta)
    if d and h and d>=h:raise ValueError('Se requiere desde<hasta')
    if zona_id is not None and (not zona_id.strip() or len(zona_id)>64 or
            re.search(r"['\\;\r\n]",zona_id) or '${' in zona_id):
        raise ValueError('zona_id contiene delimitadores SQL o está vacía')
    if sintetico is not None and type(sintetico) is not bool:raise ValueError('sintetico debe ser booleano')
    return {'base':'smartcity_'+snapshot_id,'snapshot_id':snapshot_id,'desde':d,'hasta':h,
            'zona_id':zona_id or '','sintetico':'' if sintetico is None else str(sintetico).lower()}


def sql_archivo(nombre,p):
    ruta=RAIZ/'hadoop/hive'/('esquema.sql' if nombre=='esquema' else 'consultas/'+nombre+'.sql')
    if nombre not in ('esquema','H01','H02','H03','H04','H05'):raise ValueError('Consulta desconocida')
    return ''.join('SET hivevar:'+k+'='+v+';\n' for k,v in p.items())+ruta.read_text()


def filas_tsv(texto):
    # Beeline silent escribe resultados tabulados en stdout, diagnósticos en stderr.
    return [linea.split('\t') for linea in texto.splitlines() if linea.strip()]


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('consulta',choices=['esquema','H01','H02','H03','H04','H05'])
    p.add_argument('--snapshot-id',required=True);p.add_argument('--desde');p.add_argument('--hasta')
    p.add_argument('--zona-id');p.add_argument('--sintetico',choices=['true','false'])
    p.add_argument('--salida',help='Archivo nuevo para resultado TSV; nunca sobrescribe')
    p.add_argument('--solo-sql',action='store_true',help='Generar SQL expandido para DBeaver; no declara ejecución')
    a=p.parse_args()
    params=parametros(a.snapshot_id,a.desde,a.hasta,a.zona_id,
                       None if a.sintetico is None else a.sintetico=='true')
    if a.solo_sql:
        texto=sql_archivo(a.consulta,params).splitlines(keepends=True)[len(params):]
        texto=''.join(texto)
        for k,v in params.items():texto=texto.replace('${hivevar:'+k+'}',v)
        if a.salida:
            with Path(a.salida).open('x') as f:f.write(texto)
        print(texto,end='');return
    c=Cluster()
    m=json.loads(c.hdfs('dfs','-cat','/smartcity/metadata/'+a.snapshot_id+'/manifiesto.json'))
    if m.get('estado')!='COMPLETADO' or m.get('snapshot_id')!=a.snapshot_id:
        raise ValueError('Snapshot HDFS no completado')
    resultado=c.hive(sql_archivo(a.consulta,params))
    if a.salida:
        with Path(a.salida).open('x') as f:f.write(resultado)
    print(resultado,end='')


if __name__=='__main__':main()
