"""Muestra conocida: 7 lecturas -> 2 aceptadas, 4 rechazadas, 1 duplicada."""
import argparse
from pathlib import Path
from etl.export_mongo import dump,digest,COLLECTIONS
from etl.fuentes import reading

def create(root):
    root=Path(root);root.mkdir(parents=True,exist_ok=False)
    a=reading('FIXTURE','FIX-Z1','pm25','-0.25','2025-01-01T00:00:00Z',True,'particulas','9.9','-84.1')
    b=reading('FIXTURE','FIX-Z1','pm10','2.5','2025-01-01T00:00:00Z',True,'particulas','9.9','-84.1')
    bad=dict(a,registro_id='bad',lectura_id='bad',valor='NaN');v1=dict(a,registro_id='conf',lectura_id='conf',valor='2');v2=dict(v1,valor='3')
    ev=dict(registro_id='e1',sensor_id=a['sensor_id'],zona_id=a['zona_id'],categoria='Ambiental',severidad='advertencia',fecha_utc=a['fecha_utc'],fuente='FIXTURE',sintetico=True,lectura_id=a['lectura_id'],coleccion='eventos',latitud='9.9',longitud='-84.1')
    data={'lecturas':[dump(r) for r in (a,a,b,bad,v1,v2)]+['{broken'],'eventos':[dump(ev),dump(dict(ev,registro_id='e2'))],'alertas':[],'incidentes':[]}
    m={'estado':'COMPLETADO','fuente':'fixture sintético','archivos':{}}
    for c,rows in data.items():
        p=root/(c+'.jsonl');p.write_text(''.join(r+'\n' for r in rows),encoding='utf-8');m['archivos'][p.name]={'filas':len(rows),'bytes':p.stat().st_size,'sha256':digest(p)}
    (root/'manifiesto.json').write_text(dump(m),encoding='utf-8');return m
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--salida',required=True);print(dump(create(p.parse_args().salida)))
