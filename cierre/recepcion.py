"""Inspección segura y recepción verificable, sin sobrescribir destinos."""
import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import shutil
import stat
import tarfile
import zipfile

EXPECTED = {
    'smartcity_datos_final_v1.tar.gz': '51d7bbc9cb1104f2ab1e12a2a08092869846cb6f539527ff8751fdf799c1b082',
    'smartcity_mongo_final.archive.gz': '6c3dca48cb55f0c60d14c3f25b39cf835c59297d5e0c8875b7003387cf60dc51',
    'smartcity_fuentes_originales.tar.gz': '4dadccd8394ac09c16b4b36161e15bd863a4da5ff8607923c00d439e5a96660f',
    'SmartCity_Kit_Javier_Cierre_Integral.zip': '584cc0ba8a7837766cc484cd0cc1ec313e7ba96adba55f27442fc36903d176ee',
}

def safe_name(name):
    p = PurePosixPath(name)
    if p.is_absolute() or '..' in p.parts or '\\' in name or ':' in name:
        raise ValueError('Ruta de archivo no permitida')
    return name


def inspect(path, expected):
    path = Path(path)
    with path.open('rb') as f:
        sha = hashlib.file_digest(f, 'sha256').hexdigest()
    if sha != expected:
        raise ValueError('SHA-256 incorrecto: ' + path.name)
    members = []
    if path.name.endswith('.zip'):
        with zipfile.ZipFile(path) as z:
            for m in z.infolist():
                safe_name(m.filename)
                if stat.S_ISLNK(m.external_attr >> 16):
                    raise ValueError('Enlace ZIP no permitido')
                members.append({'nombre': m.filename, 'bytes': m.file_size})
    elif path.name.endswith('.tar.gz'):
        with tarfile.open(path, 'r:gz') as t:
            for m in t:
                safe_name(m.name)
                if not (m.isfile() or m.isdir()):
                    raise ValueError('Enlace o archivo especial TAR no permitido')
                members.append({'nombre': m.name, 'bytes': m.size})
    names = [m['nombre'] for m in members]
    if len(names) != len(set(names)):
        raise ValueError('Miembros repetidos')
    return dict(archivo=str(path.resolve()), bytes=path.stat().st_size, sha256=sha,
                bytes_extraidos=sum(m['bytes'] for m in members), miembros=members)


def extract(path, destination, expected, reserve=5_000_000_000):
    """Valida todo antes de crear un destino exclusivo; reserva adicional configurable."""
    info = inspect(path, expected)
    destination = Path(destination)
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(destination)
    if shutil.disk_usage(destination.parent).free < info['bytes_extraidos'] + reserve:
        raise OSError('Espacio libre insuficiente')
    destination.mkdir()
    if str(path).endswith('.zip'):
        with zipfile.ZipFile(path) as z:
            z.extractall(destination)
    elif str(path).endswith('.tar.gz'):
        with tarfile.open(path, 'r:gz') as t:
            t.extractall(destination, filter='data')
    else:
        raise ValueError('El respaldo Mongo se restaura, no se extrae como TAR')
    return info


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--recepcion', required=True, type=Path)
    p.add_argument('--salida', required=True, type=Path)
    a = p.parse_args()
    if a.salida.exists(): p.error('La evidencia debe ser nueva')
    result = [inspect(a.recepcion / n, h) for n, h in EXPECTED.items()]
    with a.salida.open('x', encoding='utf-8') as f:
        json.dump({'estado': 'PASS', 'archivos': result}, f, ensure_ascii=False, indent=2)

if __name__ == '__main__': main()
