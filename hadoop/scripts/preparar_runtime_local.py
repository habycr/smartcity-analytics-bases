#!/usr/bin/env python3
"""Extrae binarios oficiales para diagnóstico nativo SIN acreditar contenedores.

Mismo artefacto inmutable que Compose; no instala servicios, Java ni Docker globales.
Comprueba SHA-256 de cada capa antes de extraer solo Hadoop/Hive/JRE a un destino
nuevo. El backend local es una alternativa de diagnóstico cuando falta Docker.
"""
import argparse
import hashlib
import json
import os
import platform
import tarfile
import urllib.request
from pathlib import Path, PurePosixPath

IMAGEN = 'sha256:848e58e8bd760a6f58f218621758ee59ce5de234286c90a10bc9a736c8c8aacc'
PREFIJOS = ('opt/hadoop/', 'opt/hive/', 'usr/local/openjdk-8/')


def preparar(destino, reanudar=False):
    if platform.machine() != 'x86_64':
        raise ValueError('Este digest fija linux/amd64')
    destino = Path(destino).resolve()
    if destino.exists() and not reanudar:
        raise ValueError('Use un destino NUEVO; no se sobrescribe un runtime')
    if destino.exists() and reanudar:
        if not (destino/'imagen.json').is_file() or 'sha256:'+hashlib.sha256((destino/'imagen.json').read_bytes()).hexdigest()!=IMAGEN:
            raise ValueError('Solo se reanuda un runtime propio con manifiesto verificado')
    destino.mkdir(parents=True, exist_ok=reanudar)
    def abrir(ruta):
        # Los tokens Docker Hub expiran mientras se descarga una capa grande.
        token = json.load(urllib.request.urlopen(
            'https://auth.docker.io/token?service=registry.docker.io&scope=repository:apache/hive:pull'))['token']
        return urllib.request.urlopen(urllib.request.Request(
            'https://registry-1.docker.io/v2/apache/hive/'+ruta,
            headers={'Authorization': 'Bearer '+token,
                     'Accept': 'application/vnd.docker.distribution.manifest.v2+json'}), timeout=120)
    with abrir('manifests/'+IMAGEN) as f:
        contenido = f.read()
    if 'sha256:'+hashlib.sha256(contenido).hexdigest() != IMAGEN:
        raise ValueError('Manifiesto de imagen no coincide con digest')
    manifiesto = json.loads(contenido)
    (destino/'imagen.json').write_bytes(contenido)
    seleccion = {3, 4, 5, 9, 11}  # JRE, Hadoop, Hive y ajustes de configuración.
    verificados = []
    for n, capa in enumerate(manifiesto['layers']):
        if n not in seleccion:
            continue
        nombre = destino/(str(n)+'.tar.gz')
        def huella(ruta):
            h=hashlib.sha256()
            with ruta.open('rb') as f:
                for bloque in iter(lambda:f.read(1024*1024),b''):h.update(bloque)
            return 'sha256:'+h.hexdigest()
        if not nombre.exists():
            print('Descargando capa', n, capa['size'], flush=True)
            with abrir('blobs/'+capa['digest']) as origen, nombre.open('xb') as salida:
                while bloque := origen.read(1024*1024): salida.write(bloque)
        if huella(nombre) != capa['digest']:
            raise ValueError('SHA-256 de capa incorrecto')
        with tarfile.open(nombre) as archivo:
            for miembro in archivo:
                ruta = PurePosixPath(miembro.name)
                if ruta.is_absolute() or '..' in ruta.parts:
                    raise ValueError('Ruta insegura en capa')
                if miembro.name.startswith(PREFIJOS) and not ruta.name.startswith('.wh.'):
                    archivo.extract(miembro, destino, filter='data')
        verificados.append(capa['digest'])
        print('Capa verificada y extraída', n, flush=True)
    (destino/'procedencia.json').write_text(json.dumps({
        'imagen': 'apache/hive@'+IMAGEN, 'capas_sha256': verificados,
        'modo': 'binarios nativos, NO Docker; no prueba aislamiento de contenedores'}, indent=2))
    return destino


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--destino', required=True)
    p.add_argument('--reanudar',action='store_true',help='Solo runtime propio; verifica capas antes de reextraer')
    a=p.parse_args()
    print(preparar(a.destino,a.reanudar))
