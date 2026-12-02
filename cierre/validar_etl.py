"""Control Arrow por lotes y conciliación independiente de dos ETL multipart.

Las huellas multiconjunto (suma y XOR de SHA-256 por fila) son controles
probabilísticos de contenido, independientes del orden y particionado; no son
igualdad binaria Parquet ni sustituyen un diff exhaustivo cuando discrepantes.
"""
import argparse
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import pyarrow.parquet as pq

COLLECTIONS=('lecturas','eventos','alertas','incidentes')
IDS=dict(zip(COLLECTIONS,('lectura_id','evento_id','alerta_id','incidente_id')))

def canonical(value):
    if isinstance(value,Decimal):return format(value,'f')
    if isinstance(value,datetime):
        return (value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)).isoformat(timespec='microseconds')
    return value

def rows(folder):
    parts=sorted(Path(folder).glob('part-*.parquet'))
    if not parts:raise ValueError('Sin partes Parquet: '+str(folder))
    schema=pq.read_schema(parts[0])
    for p in parts:
        with pq.ParquetFile(p) as f:
            if f.schema_arrow!=schema:raise ValueError('Esquemas distintos entre partes')
            for batch in f.iter_batches(batch_size=8192):
                yield from batch.to_pylist()

def fingerprint(iterator):
    total=xor=count=0
    for row in iterator:
        b=json.dumps({k:canonical(v) for k,v in row.items()},sort_keys=True,ensure_ascii=False,allow_nan=False).encode()
        h=int.from_bytes(hashlib.sha256(b).digest(),'big');total=(total+h)%(1<<256);xor^=h;count+=1
    return {'filas':count,'suma_sha256':f'{total:064x}','xor_sha256':f'{xor:064x}'}

def validate(root):
    root=Path(root);quality=json.loads((root/'calidad.json').read_text());out={}
    if quality.get('estado')!='COMPLETADO':raise ValueError('ETL no completado')
    refs={r['lectura_id'] for r in rows(root/'curated/eventos') if r['lectura_id'] is not None}
    for c in COLLECTIONS:
        counts=quality['colecciones'][c]
        if counts['entrada']!=sum(counts[k] for k in ('aceptados','rechazados','duplicados')):raise ValueError('No concilia '+c)
        sources=Counter();variables=Counter();low=high=None
        def checked():
            nonlocal low,high
            for row in rows(root/'curated'/c):
                for name in (IDS[c],'zona_id','fecha_utc','fuente','sintetico'):
                    if row[name] is None:raise ValueError('Nulo requerido: '+c+'.'+name)
                if type(row['sintetico']) is not bool:raise ValueError('Naturaleza no booleana')
                if not isinstance(row['fecha_utc'],datetime):raise ValueError('Timestamp perdido')
                for name in (IDS[c],'zona_id','fuente'):
                    if not isinstance(row[name],str) or not row[name].strip():raise ValueError('Identificador/fuente inválido')
                lat,lon=row['latitud'],row['longitud']
                if (lat is None)!=(lon is None) or lat is not None and not (-90<=lat<=90 and -180<=lon<=180):raise ValueError('Coordenadas inválidas')
                date=canonical(row['fecha_utc']);low=min(low,date) if low else date;high=max(high,date) if high else date
                sources[(row['fuente'],row['sintetico'])]+=1
                if c=='lecturas':
                    if not isinstance(row['valor'],Decimal):raise ValueError('Decimal perdido')
                    variables[(row['variable'],row['unidad'],row['fuente'],row['sintetico'])]+=1
                    refs.discard(row['lectura_id'])
                yield row
        fp=fingerprint(checked())
        if fp['filas']!=counts['aceptados']:raise ValueError('Aceptados distintos: '+c)
        for zone,key in [('rechazos','rechazados'),('duplicados','duplicados')]:
            if sum(pq.read_metadata(f).num_rows for f in (root/zone/c).glob('part-*.parquet'))!=counts[key]:raise ValueError('Calidad distinta: '+c)
        out[c]={'huella':fp,'desde':low,'hasta':high,'fuentes':[{'fuente':k[0],'sintetico':k[1],'filas':v} for k,v in sorted(sources.items())],
                'variables':[{'variable':k[0],'unidad':k[1],'fuente':k[2],'sintetico':k[3],'filas':v} for k,v in sorted(variables.items())]}
    if refs:raise ValueError('Eventos con referencias fuera del snapshot')
    return out

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--etl',required=True,type=Path);p.add_argument('--comparar',type=Path);p.add_argument('--salida',required=True,type=Path);a=p.parse_args()
    if a.salida.exists():p.error('Salida debe ser nueva')
    result={'estado':'EN_PROCESO'}
    try:
        result['actual']=validate(a.etl)
        if a.comparar:
            result['referencia']=validate(a.comparar)
            if result['actual']!=result['referencia']:raise ValueError('Contenido, fuentes o intervalos distintos entre ETL')
        result['estado']='PASS'
    except Exception as e:result.update(estado='FAIL',error=str(e));raise
    finally:
        with a.salida.open('x') as f:json.dump(result,f,indent=2,ensure_ascii=False)

if __name__=='__main__':main()
