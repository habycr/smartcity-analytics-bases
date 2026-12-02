"""Registra publicaciones que el ejecutor ha revisado, sin mezclar snapshots."""
import argparse,json,re,os
from pathlib import Path
from uuid import uuid4

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--runs',required=True);p.add_argument('--run-id',action='append',required=True);a=p.parse_args()
    root=Path(a.runs);dest=root/'aprobados.json';approved=json.loads(dest.read_text(encoding='utf-8')) if dest.exists() else {};snapshot=None
    for run in [*approved.values(),*a.run_id]:
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,79}',run):raise ValueError('run_id inválido')
        folder=root/run;m=json.loads((folder/'manifiesto.json').read_text(encoding='utf-8'))
        if m['estado']!='COMPLETADO' or m['run_id']!=run or m['version_contrato']!='smartcity.spark.salidas.v1' or not list((folder/'parquet').glob('part-*.parquet')):raise ValueError('Publicación no completada')
        if snapshot is None:snapshot=m['snapshot_id']
        if snapshot!=m['snapshot_id']:raise ValueError('Usa raíz separada por snapshot')
        approved[m['consulta']]=run
    tmp=root/('aprobados-'+uuid4().hex+'.tmp');tmp.write_text(json.dumps(approved,indent=2),encoding='utf-8');os.replace(tmp,dest);print(json.dumps(approved,indent=2))
if __name__=='__main__':main()
