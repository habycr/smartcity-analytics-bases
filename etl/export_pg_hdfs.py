"""CSV PostgreSQL de catálogo/mediciones, snapshot independiente y publicación opcional HDFS."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
from datetime import datetime,timezone
import re

QUERIES={
    'sensores.csv':('public.vw_catalogo_sensores','SELECT * FROM public.vw_catalogo_sensores ORDER BY id_sensor'),
    'mediciones.csv':('public.vw_exportacion_hdfs','SELECT id_observacion,sensor_id,zona_id,tipo_sensor,variable,valor,unidad,fecha_utc,fuente,sintetico,latitud,longitud FROM public.vw_exportacion_hdfs ORDER BY id_observacion'),
}

def measure(path):
    with path.open('rb') as f: sha=hashlib.file_digest(f,'sha256').hexdigest()
    with path.open(encoding='utf-8',newline='') as f:
        rows=csv.reader(f);header=next(rows);n=sum(1 for _ in rows)
    return {'bytes':path.stat().st_size,'sha256':sha,'filas':n,'columnas':header}

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--salida',required=True);p.add_argument('--snapshot-id',required=True);p.add_argument('--publicar-hdfs',action='store_true');a=p.parse_args()
    if not re.fullmatch(r'[a-z][a-z0-9_]{0,39}',a.snapshot_id):p.error('snapshot id inválido')
    if not os.environ.get('SMARTCITY_PG_DSN'):p.error('Falta SMARTCITY_PG_DSN autorizado')
    import psycopg
    root=Path(a.salida).resolve();root.mkdir(parents=True,exist_ok=False)
    manifest={'estado':'EN_PROCESO','snapshot_id':a.snapshot_id,'fuente':'PostgreSQL; no concatenar con Mongo/NOAA',
              'fecha_utc':datetime.now(timezone.utc).isoformat(),'archivos':{}}
    try:
        with psycopg.connect(os.environ['SMARTCITY_PG_DSN'],connect_timeout=5) as conn:
            conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');conn.execute("SET LOCAL TIME ZONE 'UTC'");conn.execute("SET LOCAL client_encoding TO 'UTF8'")
            with conn.cursor() as cur:
                for name,(view,query) in QUERIES.items():
                    cur.execute('SELECT count(*) FROM '+view);expected=cur.fetchone()[0]
                    path=root/name
                    with cur.copy('COPY ('+query+') TO STDOUT WITH (FORMAT CSV, HEADER TRUE)') as copy, path.open('xb') as out:
                        for block in copy:out.write(block)
                    item=measure(path)
                    if item['filas']!=expected:raise ValueError('Conteo CSV no coincide: '+name)
                    manifest['archivos'][name]=item
        if manifest['archivos']['mediciones.csv']['filas']<100000:raise ValueError('PostgreSQL no alcanza 100.000 mediciones')
        if a.publicar_hdfs:
            from hadoop.cluster import Cluster
            c=Cluster();c.esperar('hdfs');c.preparar_hdfs()
            for name,zone in [('sensores.csv','sensores'),('mediciones.csv','mediciones')]:
                dest=f'/smartcity/raw/{zone}/{a.snapshot_id}';c.hdfs('dfs','-mkdir',dest);c.subir(root/name,dest+'/'+name);c.hdfs('dfs','-setrep','-w','2',dest+'/'+name)
                manifest['archivos'][name]['ruta_hdfs']=dest+'/'+name
            meta='/smartcity/metadata/'+a.snapshot_id;c.hdfs('dfs','-mkdir',meta)
        manifest['estado']='COMPLETADO'
        if a.publicar_hdfs:
            (root/'manifiesto.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2),encoding='utf-8')
            c.subir(root/'manifiesto.json',meta+'/manifiesto.json')
    except Exception as exc:
        manifest['estado']='FALLIDO';manifest['error_tipo']=type(exc).__name__;raise
    finally:
        (root/'manifiesto.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps(manifest,ensure_ascii=False,indent=2))
if __name__=='__main__':main()
