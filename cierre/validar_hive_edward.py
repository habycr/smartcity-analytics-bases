"""Control independiente para el snapshot multipart final, sin escrituras en HDFS."""
import argparse, json
from collections import Counter, defaultdict
from contextlib import closing
from datetime import timezone
from decimal import Decimal, localcontext, ROUND_HALF_UP
from pathlib import Path
import pyarrow.parquet as pq
from hadoop.hive import filas_tsv
from hadoop.referencia import comparar

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--etl',required=True,type=Path)
    p.add_argument('--evidencia',required=True,type=Path)
    a=p.parse_args(); root=a.etl/'curated'
    n=Counter(); d=Counter(); t=Counter(); ev=Counter(); sums=defaultdict(Decimal)
    for table in ('lecturas','eventos'):
        parts=sorted((root/table).glob('part-*.parquet'))
        if not parts: raise ValueError(f'Sin partes de {table}')
        for path in parts:
            cols=['sensor_id','zona_id','fuente','sintetico','fecha_utc']
            if table=='lecturas': cols+=['variable','unidad','valor']
            with closing(pq.ParquetFile(path)) as f:
                for batch in f.iter_batches(batch_size=8192,columns=cols):
                    for r in batch.to_pylist():
                        k=(r['sensor_id'],r['fuente'],r['sintetico'])
                        if table=='eventos': ev[(r['zona_id'],r['fuente'],r['sintetico'])]+=1; continue
                        n[k]+=1
                        dt=r['fecha_utc']; dt=dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
                        d[(k[0],dt.date().isoformat(),k[1],k[2])]+=1
                        if r['variable']=='temperatura':
                            key=(r['unidad'],r['fuente'],r['sintetico']); t[key]+=1; sums[key]+=r['valor']
    def text(x): return str(x).lower() if type(x) is bool else str(x)
    def rows(c,order): return [[*map(text,k),str(c[k])] for k in sorted(c,key=order)]
    rank=Counter(); src=defaultdict(set); nat=defaultdict(Counter)
    for (sensor,fuente,sintetico),v in n.items(): rank[sensor]+=v; src[sensor].add(fuente); nat[sensor][sintetico]+=v
    winner=min(rank,key=lambda k:(-rank[k],k))
    h3=[]
    with localcontext() as ctx:
        ctx.prec=60
        for k in sorted(t):
            avg=(sums[k]/t[k]).quantize(Decimal('.0000000001'),rounding=ROUND_HALF_UP)
            h3.append([*map(text,k),str(t[k]),format(avg,'f')])
    expected={'H01':rows(n,lambda k:(-n[k],*k)),
              'H02':[[winner,str(rank[winner]),str(len(src[winner])),str(nat[winner][True]),str(nat[winner][False])]],
              'H03':h3,'H04':rows(ev,lambda k:(-ev[k],*k)),
              'H05':rows(d,lambda k:(k[1],k[0],k[2],k[3]))}
    assert sum(n.values())==2071956 and sum(ev.values())==62, 'Población inesperada'
    assert sum(v for k,v in t.items() if k[1]=='NOAA ISD Global Hourly' and not k[2])==21582
    assert sum(v for k,v in t.items() if k[2])==2880
    report={}
    for q,control in expected.items():
        try:
            comparar(filas_tsv((a.evidencia/f'{q}.tsv').read_text(encoding='utf-8')),control,q)
            report[q]={'estado':'PASS','grupos':len(control)}
        except Exception as exc: report[q]={'estado':'FAIL','error':str(exc)}
    out={'estado':'COMPLETADO' if all(x['estado']=='PASS' for x in report.values()) else 'FALLIDO','lecturas':sum(n.values()),'eventos':sum(ev.values()),'consultas':report}
    with (a.evidencia/'control_hive_final.json').open('x',encoding='utf-8') as f: json.dump(out,f,ensure_ascii=False,indent=2)
    print(json.dumps(out,ensure_ascii=False,indent=2))
    return 0 if out['estado']=='COMPLETADO' else 1
if __name__=='__main__': raise SystemExit(main())
