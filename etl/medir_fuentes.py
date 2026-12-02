"""Inventario reproducible de bytes originales, comprimidos y SHA-256."""
import argparse,json,zipfile
from pathlib import Path
from etl.export_mongo import digest

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--datos',default='datos/reales');p.add_argument('--salida',required=True);a=p.parse_args();root=Path(a.datos)
    paths=[root/x for x in ('hourly_88101_2025.zip','hourly_81102_2025.zip','aqs_sites.zip','aqs_monitors.zip')]+sorted((root/'noaa').glob('*.csv'))
    records=[]
    for f in paths:
        if not f.is_file():records.append({'archivo':str(f),'estado':'AUSENTE'});continue
        r={'archivo':str(f),'bytes_archivo':f.stat().st_size,'sha256':digest(f),'estado':'DISPONIBLE'}
        if f.suffix=='.zip':
            with zipfile.ZipFile(f) as z:r['bytes_descomprimidos']=sum(i.file_size for i in z.infolist() if not i.is_dir())
        else:r['bytes_descomprimidos']=r['bytes_archivo']
        records.append(r)
    output=Path(a.salida);output.parent.mkdir(parents=True,exist_ok=True)
    with output.open('x',encoding='utf-8') as file:json.dump(records,file,ensure_ascii=False,indent=2)
    print(json.dumps(records,ensure_ascii=False,indent=2))
if __name__=='__main__':main()
