"""Publica y recupera un árbol Spark íntegro con comandos HDFS por lotes.

Valida esquema/conteo con el lector original; reserva destino nuevo y publica
su manifiesto de integridad al final. Temporales propios UUID, nunca snapshots
anteriores. No modifica manifiestos analíticos ni archivos de resultados.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import tempfile
from uuid import uuid4
from app.adapters.spark import validated_batches
from etl.hdfs import validate
from hadoop.cluster import Cluster


def sha(path):
    with path.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()


def prepare(root,sid):
    root=Path(root).resolve();approved=json.loads((root/'aprobados.json').read_text())
    if set(approved)!={f'S{i:02}' for i in range(1,11)}:raise ValueError('Se requieren diez publicaciones aprobadas')
    runs=set(approved.values())
    if len(runs)!=10:raise ValueError('Cada consulta requiere un run_id distinto')
    for run in runs:
        if not isinstance(run,str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,79}',run):raise ValueError('run_id inválido')
    if (root/'s05-perfil-movilidad').exists():runs.add('s05-perfil-movilidad')
    for run in runs:
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,79}',run):raise ValueError('run_id inválido')
        m,schema,batches,kind=validated_batches(root/run,None,'Conectado')
        if m['snapshot_id']!=sid or m['consulta'] not in approved or (run in approved.values() and approved[m['consulta']]!=run):raise ValueError('Publicación ajena al snapshot/aprobación')
        if sum(len(b) for b in batches)!=m['cantidad_resultados']:raise ValueError('Conteo distinto de manifiesto')
    files=[]
    for path in sorted(root.rglob('*')):
        rel=path.relative_to(root)
        if any(x.startswith('.') for x in rel.parts):continue
        if path.is_symlink():raise ValueError('Enlace no permitido en publicaciones')
        if not path.is_file():continue
        if len(rel.parts)>1 and rel.parts[0] not in runs:raise ValueError('Directorio no aprobado')
        if len(rel.parts)==1 and path.name not in {'aprobados.json','cierre.json','entrada_cierre.json'}:raise ValueError('Archivo raíz inesperado')
        files.append({'ruta':rel.as_posix(),'bytes':path.stat().st_size,'sha256':sha(path)})
    return files


def remote_hashes(c,base,files):
    args=['docker','compose','-p',c.proyecto,'-f',str(Path(__file__).resolve().parents[1]/'hadoop/compose.yaml'),'exec','-T','namenode','sha256sum','--']
    text=c.ejecutar(args+[base+'/'+x['ruta'] for x in files])
    actual={line[66:]:line[:64] for line in text.splitlines()}
    if len(actual)!=len(files):raise ValueError('Número de hashes remoto distinto')
    for f in files:
        if actual.get(base+'/'+f['ruta'])!=f['sha256']:raise ValueError('SHA-256 remoto distinto: '+f['ruta'])


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--runs',required=True,type=Path);p.add_argument('--snapshot-id',required=True);p.add_argument('--salida',required=True,type=Path);a=p.parse_args()
    sid=validate(a.snapshot_id)
    if a.salida.exists():p.error('Evidencia debe ser nueva')
    files=prepare(a.runs,sid);c=Cluster();dest='/smartcity/analytics/spark/'+sid
    result={'estado':'EN_PROCESO','snapshot_id':sid,'destino':dest,'archivos':files}
    stage='/data/transfer/cierre_'+uuid4().hex;recover='/data/descarga/cierre_'+uuid4().hex
    base=['docker','compose','-p',c.proyecto,'-f',str(Path(__file__).resolve().parents[1]/'hadoop/compose.yaml')]
    created=[]
    try:
        c.hdfs('dfs','-mkdir',dest)
        with tempfile.TemporaryDirectory(prefix='smartcity-publicacion-hdfs-',dir=a.runs.resolve().parent) as tmp:
            local=Path(tmp)/'publicacion';local.mkdir()
            # Copias pequeñas por archivo: no lecturas en listas; solo rutas/hash.
            import os
            for f in files:
                target=local/f['ruta'];target.parent.mkdir(parents=True,exist_ok=True);os.link(a.runs/f['ruta'],target)
            c.ejecutar(base+['exec','-T','namenode','mkdir','-p','/data/transfer'])
            c.ejecutar(base+['exec','-T','namenode','mkdir',stage]);created.append(stage)
            c.ejecutar(base+['cp',str(local)+'/.','namenode:'+stage])
            remote_hashes(c,stage,files)
            children=sorted({f['ruta'].split('/')[0] for f in files})
            c.hdfs('dfs','-put',*[stage+'/'+name for name in children],dest)
            c.hdfs('dfs','-setrep','-w','2',dest)
            # Recuperación HDFS a un temporal del contenedor y comparación completa.
            c.ejecutar(base+['exec','-T','namenode','mkdir','-p','/data/descarga'])
            c.ejecutar(base+['exec','-T','namenode','mkdir',recover]);created.append(recover)
            c.hdfs('dfs','-get',dest,recover)
            remote_hashes(c,recover+'/'+sid,files)
            result.update(estado='PASS',recuperacion='SHA-256 de todos los archivos recuperados de HDFS',bytes=sum(f['bytes'] for f in files))
            marker=Path(tmp)/'manifiesto_hdfs.json';marker.write_text(json.dumps(result,ensure_ascii=False),encoding='utf-8')
            c.subir(marker,dest+'/manifiesto_hdfs.json')
    except Exception as e:result.update(estado='FAIL',error=str(e));raise
    finally:
        for path in created:
            if not re.fullmatch(r'/data/(transfer|descarga)/cierre_[0-9a-f]{32}',path):raise ValueError('Temporal no propio')
            try:c.ejecutar(base+['exec','-T','namenode','rm','-rf','--',path])
            except Exception as e:result.update(estado='FAIL',error_limpieza=type(e).__name__)
        with a.salida.open('x') as f:json.dump(result,f,indent=2,ensure_ascii=False)
    return int(result['estado']!='PASS')

if __name__=='__main__':raise SystemExit(main())
