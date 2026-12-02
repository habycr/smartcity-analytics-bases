"""Normaliza el CSV de vw_exportacion_hdfs como snapshot independiente de Mongo."""
import argparse,csv,json
from datetime import datetime,timezone
from pathlib import Path
from etl.export_mongo import digest,dump,COLLECTIONS

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--csv',required=True);p.add_argument('--salida',required=True);a=p.parse_args();root=Path(a.salida);root.mkdir(parents=True,exist_ok=False);n=0
    with open(a.csv,encoding='utf-8-sig',newline='') as src,(root/'lecturas.jsonl').open('x',encoding='utf-8',newline='\n') as dst:
        for r in csv.DictReader(src):
            id='pg:medicion:'+r.pop('id_observacion');r['registro_id']=r['lectura_id']=id;r['coleccion']='lecturas';r['sintetico']={'true':True,'false':False,'t':True,'f':False}.get(r['sintetico'].lower());dt=datetime.fromisoformat(r['fecha_utc'].replace('Z','+00:00'));r['fecha_utc']=dt.astimezone(timezone.utc).isoformat().replace('+00:00','Z') if dt.tzinfo else None
            for k in ('latitud','longitud'):
                if not r.get(k):r[k]=None
            dst.write(dump(r)+'\n');n+=1
    for c in COLLECTIONS[1:]:(root/(c+'.jsonl')).touch()
    m={'estado':'COMPLETADO','fuente':'PostgreSQL CSV separado','sha256_csv':digest(a.csv),'archivos':{}}
    for c in COLLECTIONS:
        f=root/(c+'.jsonl');m['archivos'][f.name]={'filas':n if c=='lecturas' else 0,'bytes':f.stat().st_size,'sha256':digest(f)}
    (root/'manifiesto.json').write_text(dump(m),encoding='utf-8')
if __name__=='__main__':main()
