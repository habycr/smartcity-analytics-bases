"""Publica snapshots nuevos e inmutables en HDFS, con manifiesto al completar."""
import argparse
import json
from pathlib import Path
import tempfile
import time
import pyarrow.compute as pc
import pyarrow.parquet as pq

from hadoop.cluster import Cluster
from hadoop.ingesta import identificador, sha256, LECTURAS, EVENTOS


def validar_parquet(ruta,tipo):
    esquema=LECTURAS if tipo=='lecturas' else EVENTOS
    opcionales={'latitud','longitud'} if tipo=='lecturas' else {'lectura_id'}
    f=pq.ParquetFile(ruta)
    if not f.schema_arrow.equals(esquema,check_metadata=False):raise ValueError('Esquema Parquet incompatible')
    for lote in f.iter_batches(batch_size=4096):
        for col,campo in zip(lote.columns,esquema):
            if campo.name not in opcionales and col.null_count:raise ValueError('Nulo Parquet: '+campo.name)
            if str(campo.type)=='string' and campo.name not in opcionales:
                if pc.any(pc.equal(pc.utf8_trim_whitespace(col),'')).as_py():raise ValueError('Cadena vacía Parquet')
    return f.metadata.num_rows


def cargar(c,raiz):
    raiz=Path(raiz).resolve();m=json.loads((raiz/'manifiesto.json').read_text())
    sid=identificador(m['snapshot_id'])
    if m.get('version')!='smartcity.hadoop.entrada.v1' or m.get('estado')!='COMPLETADO':
        raise ValueError('Snapshot no completado o contrato incompatible')
    for tipo in ('lecturas','eventos'):
        for carpeta,archivo,clave in [('raw','datos.jsonl','raw_sha256'),('curated','datos.parquet','parquet_sha256')]:
            if sha256(raiz/carpeta/tipo/archivo)!=m[tipo][clave]:raise ValueError('SHA-256 de entrada alterado')
        if validar_parquet(raiz/'curated'/tipo/'datos.parquet',tipo)!=m[tipo]['validos']:
            raise ValueError('Conteo Parquet incompatible con manifiesto')
    c.esperar('hdfs');c.preparar_hdfs()
    meta='/smartcity/metadata/'+sid
    c.hdfs('dfs','-mkdir',meta)  # Reserva atómica; repetir siempre falla sin tocar datos.
    t=time.perf_counter();archivos=[]
    for tipo,nombre in [('lecturas','mediciones'),('eventos','eventos')]:
        for carpeta,archivo in [('raw','datos.jsonl'),('curated','datos.parquet')]:
            ruta='/smartcity/'+carpeta+'/'+nombre+'/'+sid
            c.hdfs('dfs','-mkdir',ruta)
            c.subir(raiz/carpeta/tipo/archivo,ruta+'/'+archivo)
            c.hdfs('dfs','-setrep','-w','2',ruta+'/'+archivo)
            archivos.append({'ruta':ruta+'/'+archivo,'bytes':(raiz/carpeta/tipo/archivo).stat().st_size,
                             'sha256':sha256(raiz/carpeta/tipo/archivo)})
    publicado={**m,'hdfs':{'fs':c.hdfs('getconf','-confKey','fs.defaultFS').strip(),
        'archivos':archivos,'replicacion_solicitada':2,'segundos_transferencia':time.perf_counter()-t}}
    with tempfile.TemporaryDirectory(prefix='smartcity-manifiesto-') as tmp:
        f=Path(tmp)/'manifiesto.json';f.write_text(json.dumps(publicado,indent=2,ensure_ascii=False))
        c.subir(f,meta+'/manifiesto.json')  # Solo aparece si todas las cargas terminaron.
    return publicado


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--snapshot',required=True)
    print(json.dumps(cargar(Cluster(),p.parse_args().snapshot),ensure_ascii=False,indent=2))
