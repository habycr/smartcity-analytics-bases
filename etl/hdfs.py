"""Usa el controlador de Dylan; raw verificable y publicación Spark/Hive sin sobrescribir."""
import argparse,json,re,tempfile
from pathlib import Path
from etl.export_mongo import digest,dump,COLLECTIONS

def validate(s):
    if not re.fullmatch(r'[a-z][a-z0-9_]{0,49}',s):raise ValueError('snapshot: minúsculas, dígitos y _, máximo 50')
    return s

def push_raw(c,local,sid):
    sid=validate(sid);local=Path(local);m=json.loads((local/'manifiesto.json').read_text(encoding='utf-8'))
    if m['estado']!='COMPLETADO' or set(m['archivos'])!={x+'.jsonl' for x in COLLECTIONS}:raise ValueError('RAW incompleto')
    # Verificar todos los archivos ANTES de reservar el snapshot remoto.
    for name, info in m['archivos'].items():
        f=local/name
        if not f.is_file() or f.is_symlink() or f.stat().st_size!=info['bytes'] or digest(f)!=info['sha256']:
            raise ValueError('RAW alterado: '+name)
    root='/smartcity/raw/fuentes/'+sid;c.hdfs('dfs','-mkdir',root)
    for file,info in m['archivos'].items():
        if file not in {x+'.jsonl' for x in COLLECTIONS}:raise ValueError('Archivo inesperado')
        if digest(local/file)!=info['sha256']:raise ValueError('RAW alterado')
        c.subir(local/file,root+'/'+file)
        c.hdfs('dfs','-setrep','-w','2',root+'/'+file)
    c.subir(local/'manifiesto.json',root+'/manifiesto.json')
    return root

def pull_raw(c,local,sid):
    sid=validate(sid);local=Path(local);local.mkdir(parents=True,exist_ok=False);root='/smartcity/raw/fuentes/'+sid
    c.descargar(root+'/manifiesto.json',local/'manifiesto.json');m=json.loads((local/'manifiesto.json').read_text(encoding='utf-8'))
    if m['estado']!='COMPLETADO' or set(m['archivos'])!={x+'.jsonl' for x in COLLECTIONS}:raise ValueError('RAW no completado')
    for file,info in m['archivos'].items():
        if file not in {x+'.jsonl' for x in COLLECTIONS}:raise ValueError('Archivo inesperado')
        c.descargar(root+'/'+file,local/file)
        if digest(local/file)!=info['sha256']:raise ValueError('Descarga HDFS alterada')
    print('SHA-256 HDFS verificado:',root)

def publish(c,local,sid):
    sid=validate(sid);local=Path(local);m=json.loads((local/'calidad.json').read_text(encoding='utf-8'))
    if m['estado']!='COMPLETADO' or m.get('eventos_referencia_fuera_snapshot')!=0 or m.get('condiciones_originales_mixtas')!=[]:raise ValueError('ETL incompleto o con conflictos')
    import pyarrow.parquet as pq
    for coll in COLLECTIONS:
        parts=sorted((local/'curated'/coll).glob('part-*.parquet'))
        if not parts or any(f.is_symlink() for f in parts):raise ValueError('Faltan partes regulares: '+coll)
        counts=m['colecciones'][coll]
        if counts['entrada']!=sum(counts[k] for k in ('aceptados','rechazados','duplicados')):raise ValueError('Conteos no reconcilian: '+coll)
        if sum(pq.read_metadata(f).num_rows for f in parts)!=counts['aceptados']:raise ValueError('Parquet no concilia: '+coll)
    meta='/smartcity/metadata/'+sid;c.hdfs('dfs','-mkdir',meta)
    files=[]
    for coll in COLLECTIONS:
        path='/smartcity/curated/'+('mediciones' if coll=='lecturas' else coll)+'/'+sid
        c.hdfs('dfs','-mkdir','-p',path.rsplit('/',1)[0]);c.hdfs('dfs','-mkdir',path)
        parts=sorted((local/'curated'/coll).glob('part-*.parquet'))
        if not parts:raise ValueError('Faltan partes '+coll)
        for f in parts:
            c.subir(f,path+'/'+f.name);c.hdfs('dfs','-setrep','-w','2',path+'/'+f.name);files.append({'ruta':path+'/'+f.name,'bytes':f.stat().st_size,'sha256':digest(f)})
    # Hive de Dylan usa únicamente estado y snapshot_id para autorizar el DDL.
    with tempfile.TemporaryDirectory() as tmp:
        f=Path(tmp)/'manifiesto.json';f.write_text(dump({'estado':'COMPLETADO','snapshot_id':sid,'version':'smartcity.edward.etl.v1','calidad':m,'archivos':files}),encoding='utf-8');c.subir(f,meta+'/manifiesto.json')

def main():
    from hadoop.cluster import Cluster
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('accion',choices=['subir-raw','recuperar-raw','publicar']);p.add_argument('--local',required=True);p.add_argument('--snapshot-id',required=True);a=p.parse_args();sid=validate(a.snapshot_id);c=Cluster();c.esperar('hdfs');c.preparar_hdfs()
    if a.accion=='subir-raw':print(push_raw(c,a.local,sid))
    elif a.accion=='recuperar-raw':pull_raw(c,a.local,sid)
    else:publish(c,a.local,sid)
if __name__=='__main__':main()
