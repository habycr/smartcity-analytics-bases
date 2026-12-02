"""NOAA Global Hourly + escenario urbano determinista, separado de EPA."""
import argparse,csv,json,math,random,hashlib,shutil
from datetime import datetime,timedelta,timezone
from decimal import Decimal
from pathlib import Path
from urllib.request import urlopen
from etl.export_mongo import digest,dump,COLLECTIONS

BASE='https://noaa-global-hourly-pds.s3.amazonaws.com'
STATION='72503014732'
UNITS={'vehiculos':'vehículos','velocidad':'km/h','congestion':'%','tiempo_viaje':'min','temperatura':'°C','humedad':'%','co2':'ppm','energia_intervalo':'kWh','pm25':'µg/m³','pm10':'µg/m³'}

def reading(source,zone,variable,value,ts,synthetic,kind,lat=None,lon=None):
    sensor=zone+'-'+variable
    identity='obs:'+hashlib.sha256('|'.join((source,sensor,ts)).encode()).hexdigest()
    return dict(registro_id=identity,lectura_id=identity,sensor_id=sensor,zona_id=zone,variable=variable,valor=str(value),unidad=UNITS[variable],fecha_utc=ts,fuente=source,sintetico=synthetic,tipo_sensor=kind,latitud=lat,longitud=lon,coleccion='lecturas')

def noaa(file):
    with open(file,encoding='utf-8-sig',newline='') as f:
        for r in csv.DictReader(f):
            if r['STATION']!=STATION: raise ValueError('Estación inesperada')
            def value(k):
                p=(r.get(k) or '').split(',')
                if len(p)!=2 or p[1] not in ('1','5') or p[0].lstrip('+-')=='9999':return None
                return Decimal(p[0])/10
            t,dew=value('TMP'),value('DEW')
            if t is None:continue
            dt=datetime.fromisoformat(r['DATE']);ts=dt.replace(tzinfo=timezone.utc).isoformat().replace('+00:00','Z') if dt.tzinfo is None else dt.astimezone(timezone.utc).isoformat().replace('+00:00','Z')
            lat,lon=(str(round(Decimal(r[k]),6)) if r.get(k) else None for k in ('LATITUDE','LONGITUDE'))
            z='NOAA-'+STATION;src='NOAA ISD Global Hourly'
            yield reading(src,z,'temperatura',t,ts,False,'meteorologia',lat,lon)
            if dew is not None and dew<=t and t>-80 and dew>-100:
                # Humedad relativa calculada, no medida directamente (Magnus).
                rh=100*math.exp(17.625*float(dew)/(243.04+float(dew))-17.625*float(t)/(243.04+float(t)))
                rr=reading(src,z,'humedad',f'{rh:.4f}',ts,False,'meteorologia',lat,lon);rr['bson_original']=dump({'TMP':r['TMP'],'DEW':r['DEW'],'metodo':'Magnus aproximación'});yield rr

def simulate(seed=506,years=(2024,2025),days=30):
    rng=random.Random(seed);source='SIMULACION SmartCity v1';start_month=1
    for year in years:
        start=datetime(year,start_month,1,tzinfo=timezone.utc)
        for h in range(days*24):
            dt=start+timedelta(hours=h);ts=dt.isoformat().replace('+00:00','Z');hour=dt.hour;peak=1 if hour in (7,8,9,16,17,18) else 0
            for z in ('SIM-Z001','SIM-Z002'):
                congestion=round(20+50*peak+rng.uniform(0,15),3)
                vals={'vehiculos':(rng.randint(15,60)+120*peak,'movilidad'),'velocidad':(round(65-congestion*.5,3),'movilidad'),'congestion':(congestion,'movilidad'),'tiempo_viaje':(round(8+congestion*.25,3),'movilidad'),'temperatura':(round(23+4*math.sin((hour-6)*math.pi/12)+rng.random(),3),'meteorologia'),'humedad':(round(rng.uniform(50,85),3),'meteorologia'),'co2':(round(400+congestion*2+rng.random()*20,3),'calidad_aire'),'energia_intervalo':(round(50+30*peak+rng.uniform(0,20),3),'energia'),'pm25':(round(5+congestion*.3,3),'particulas'),'pm10':(round(10+congestion*.5,3),'particulas')}
                rs={v:reading(source,z,v,x,ts,True,k) for v,(x,k) in vals.items()}
                yield from rs.values()
                # Dos clases de sucesos distintas, sin coordenadas físicas inventadas.
                if h%97==0:
                    r=rs['co2']; eid='sim:evento:'+r['registro_id'];common=dict(sensor_id=r['sensor_id'],zona_id=z,fecha_utc=ts,fuente=source,sintetico=True)
                    yield dict(common,registro_id=eid,lectura_id=r['lectura_id'],categoria='Ambiental',severidad='advertencia',coleccion='eventos')
                    yield dict(common,registro_id='sim:alerta:'+eid,evento_ref=eid,variable='co2',valor=r['valor'],umbral='400',unidad='ppm',estado='pendiente',coleccion='alertas')
                if h%151==0:
                    r=rs['vehiculos'];eid='sim:movilidad:'+r['registro_id'];common=dict(sensor_id=r['sensor_id'],zona_id=z,fecha_utc=ts,fuente=source,sintetico=True,categoria='Movilidad')
                    yield dict(common,registro_id=eid,lectura_id=r['lectura_id'],severidad='critica',coleccion='eventos')
                    yield dict(common,registro_id='sim:incidente:'+eid,descripcion='Incidente simulado de movilidad',coleccion='incidentes')

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--salida',required=True);p.add_argument('--cache',default='datos/reales/noaa');p.add_argument('--sin-noaa',action='store_true');p.add_argument('--sin-simulacion',action='store_true');p.add_argument('--semilla',type=int,default=506);p.add_argument('--dias',type=int,default=30);a=p.parse_args()
    if not 1<=a.dias<=365:p.error('dias 1..365')
    root=Path(a.salida);root.mkdir(parents=True,exist_ok=False);cache=Path(a.cache);cache.mkdir(parents=True,exist_ok=True)
    m={'estado':'EN_PROCESO','fuentes':[],'semilla':a.semilla,'dias_por_anio':a.dias,'archivos':{}}
    files={c:(root/(c+'.jsonl')).open('x',encoding='utf-8',newline='\n') for c in COLLECTIONS};counts=dict.fromkeys(COLLECTIONS,0)
    def write(rows):
        n=0
        for r in rows:files[r['coleccion']].write(dump(r)+'\n');counts[r['coleccion']]+=1;n+=1
        return n
    try:
        if not a.sin_noaa:
            for year in (2024,2025):
                url=f'{BASE}/{year}/{STATION}.csv';f=cache/f'{year}-{STATION}.csv'
                if not f.exists():
                    tmp=f.with_suffix('.tmp')
                    with urlopen(url,timeout=90) as response,tmp.open('wb') as dest:shutil.copyfileobj(response,dest)
                    tmp.replace(f)
                n=write(noaa(f));m['fuentes'].append({'url':url,'archivo':str(f),'bytes':f.stat().st_size,'sha256':digest(f),'filas_normalizadas':n,'anio':year,'estacion':STATION,'fecha_registro_utc':datetime.now(timezone.utc).isoformat()})
                if not n:raise ValueError('NOAA sin registros aceptados')
        if not a.sin_simulacion:m['fuentes'].append({'fuente':'SIMULACION SmartCity v1','filas':write(simulate(a.semilla,days=a.dias)),'sintetico':True})
        m['estado']='COMPLETADO'
    except Exception:m['estado']='FALLIDO';raise
    finally:
        for c,f in files.items():
            f.close();p=root/(c+'.jsonl');m['archivos'][p.name]={'filas':counts[c],'bytes':p.stat().st_size,'sha256':digest(p)}
        (root/'manifiesto.json').write_text(dump(m),encoding='utf-8')
    print(dump(m))
if __name__=='__main__':main()
