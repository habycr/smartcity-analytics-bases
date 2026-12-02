"""Comprobación real de dos DataNodes, réplicas y seis operaciones HDFS.

No detiene servicios. rm/rmdir solamente en ruta nueva UUID de esta prueba.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import tempfile
from uuid import uuid4
from hadoop.cluster import Cluster


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--ruta',action='append',required=True);p.add_argument('--salida',required=True,type=Path);a=p.parse_args()
    if a.salida.exists():p.error('Salida debe ser nueva')
    c=Cluster();cases=[]
    def case(name,fn):
        try:detail=fn();cases.append({'caso':name,'estado':'PASS','detalle':detail})
        except Exception as e:cases.append({'caso':name,'estado':'FAIL','error':str(e)});raise
        print(name,'PASS',flush=True)
    try:
        def topology():
            report=c.hdfs('dfsadmin','-report');safe=c.hdfs('dfsadmin','-safemode','get')
            if 'Live datanodes (2)' not in report or 'OFF' not in safe:raise ValueError('Se requieren dos DataNodes y Safe Mode OFF')
            uuids=[c.ejecutar(['docker','compose','-p',c.proyecto,'-f',str(Path(__file__).resolve().parents[1]/'hadoop/compose.yaml'),'exec','-T',dn,'cat','/data/dn/current/VERSION']) for dn in ('datanode1','datanode2')]
            ids=[re.search(r'^datanodeUuid=(.+)$',text,re.M).group(1) for text in uuids]
            if len(set(ids))!=2:raise ValueError('UUID DataNodes no independientes')
            return {'uuid':ids,'safe_mode':safe.strip(),'dfsadmin':report}
        case('topologia_real',topology)
        for path in a.ruta:
            def fsck(path=path):
                text=c.hdfs('fsck',path,'-files','-blocks','-locations')
                if not re.search(r'^Status:\s+HEALTHY\s*$',text,re.M):raise ValueError('FSCK no saludable')
                blocks=[line for line in text.splitlines() if 'Live_repl=' in line]
                if not blocks:raise ValueError('Sin bloques comprobados')
                for line in blocks:
                    if not re.search(r'Live_repl=2\b',line):raise ValueError('Bloque sin dos réplicas')
                    if len(set(re.findall(r'(\d+\.\d+\.\d+\.\d+:9866)',line)))!=2:raise ValueError('Réplicas sin dos direcciones DataNode')
                return {'ruta':path,'bloques':len(blocks),'replicas_por_bloque':2,'fsck':text}
            case('fsck/'+path,fsck)
        root='/smartcity/pruebas/cierre_'+uuid4().hex
        with tempfile.TemporaryDirectory(prefix='smartcity-hdfs-cierre-') as tmp:
            src=Path(tmp)/'origen';dst=Path(tmp)/'recuperado';data=b'SmartCity prueba sintetica de integridad\n';src.write_bytes(data)
            case('mkdir',lambda:c.hdfs('dfs','-mkdir',root))
            try:
                case('put',lambda:c.subir(src,root+'/prueba.txt'))
                case('ls',lambda:c.hdfs('dfs','-ls',root))
                def cat():
                    if c.hdfs('dfs','-cat',root+'/prueba.txt').encode()!=data:raise ValueError('Contenido cat distinto')
                    return 'Contenido completo idéntico'
                case('cat',cat)
                def get():
                    c.descargar(root+'/prueba.txt',dst)
                    if dst.read_bytes()!=data:raise ValueError('Contenido get distinto')
                    return hashlib.sha256(data).hexdigest()
                case('get',get)
                def rm():
                    c.hdfs('dfs','-rm',root+'/prueba.txt')
                    if 'prueba.txt' in c.hdfs('dfs','-ls',root):raise ValueError('rm no eliminó archivo de prueba')
                    return 'Archivo de prueba ausente en listado HDFS exitoso'
                case('rm',rm)
            finally:
                # No borrar recursivamente ante un fallo: conservar artefactos para diagnóstico.
                c.hdfs('dfs','-rmdir',root)
    finally:
        with a.salida.open('x') as f:json.dump({'casos':cases},f,indent=2,ensure_ascii=False)
    return int(any(x['estado']=='FAIL' for x in cases))

if __name__=='__main__':raise SystemExit(main())
