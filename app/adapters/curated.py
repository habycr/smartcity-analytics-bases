"""Portada conectada sobre Parquet del ETL Spark; nunca sustituye por demo.

Pandas/Arrow calcula agregados de presentación; Spark sigue siendo el motor
que produce curated y las consultas S01-S10. No suma el mismo dato de PG.
"""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import json
from pathlib import Path

import pandas as pd

from app.adapters import postgres
from app.contracts import NoCoverage, Unavailable
from app.services.overview import CHART_VARIABLES, _rates, relative_change

READ = ['lectura_id','sensor_id','zona_id','tipo_sensor','variable','valor','unidad',
        'fecha_utc','fuente','sintetico','latitud','longitud']
ENVIRONMENT = {'pm25','pm10','temperatura','humedad','co2'}
MOBILITY = {'vehiculos','velocidad','congestion','tiempo_viaje'}
ENGINE = 'Parquet curated · ETL Apache Spark (agregación de presentación)'


def root(config):
    path = Path(config.spark_input).resolve()
    if path.name != 'lecturas' or path.parent.name != 'curated':
        raise Unavailable('SMARTCITY_SPARK_INPUT debe apuntar a curated/lecturas.')
    report = path.parent.parent / 'calidad.json'
    if not report.is_file() or json.loads(report.read_text(encoding='utf-8')).get('estado') != 'COMPLETADO':
        raise Unavailable('No hay reporte de calidad COMPLETADO para esta entrada.')
    return path.parent


def read(path, columns, filters):
    keys = {'zona':'zona_id', 'tipo':'tipo_sensor','variable':'variable','fuente':'fuente'}
    conditions = [(column, '==', getattr(filters, name)) for name,column in keys.items()
                  if column in columns and getattr(filters,name) is not None]
    if filters.desde is not None: conditions.append(('fecha_utc','>=',filters.desde))
    if filters.hasta is not None: conditions.append(('fecha_utc','<',filters.hasta))
    if filters.naturaleza is not None:
        if filters.naturaleza == 'desconocido': return pd.DataFrame(columns=columns)
        conditions.append(('sintetico','==',filters.naturaleza=='sintetico'))
    return pd.read_parquet(path, columns=columns, filters=conditions or None, engine='pyarrow')


def prepare(frame):
    frame = frame.rename(columns={'zona_id':'zona','tipo_sensor':'tipo'}).copy()
    frame['fecha_utc'] = pd.to_datetime(frame['fecha_utc'],utc=True)
    frame['naturaleza'] = frame['sintetico'].map({False:'real', True:'sintetico'})
    return frame


def grouped(frame, keys):
    if frame.empty: return []
    return frame.groupby(keys,sort=False,dropna=False).agg(
        cantidad=('valor','size'), suma=('valor','sum'), maximo=('valor','max')).reset_index().to_dict('records')


def counted(frame, keys):
    if frame.empty: return []
    return frame.groupby(keys,sort=False,dropna=False).size().rename('cantidad').reset_index().to_dict('records')


def catalog(config, filters):
    # Estados reales pertenecen al catálogo, no se infieren de lecturas sintéticas.
    args = postgres._overview_bindings(filters)
    with postgres._reader(config) as cur:
        return postgres._rows(cur, '''SELECT COUNT(*) AS sensores,
            COUNT(*) FILTER (WHERE estado='activo') AS activos,
            COUNT(*) FILTER (WHERE estado='inactivo') AS inactivos
            FROM public.vw_catalogo_sensores
            WHERE (%(zona)s::text IS NULL OR id_ubicacion=%(zona)s)
              AND (%(tipo)s::text IS NULL OR tipo_sensor=%(tipo)s)''', args)[0]


def previous_energy(path, filters, energy):
    # Dos ventanas completas, mismas zonas/horas y una observación por sensor/hora.
    # No comparar períodos con huecos ni mezclar fuentes.
    if energy.empty or not filters.desde or not filters.hasta: return None
    seconds=(filters.hasta-filters.desde).total_seconds()
    if seconds<=0 or seconds%3600 or filters.desde.minute or filters.desde.second: return None
    prior=replace(filters, desde=filters.desde-(filters.hasta-filters.desde), hasta=filters.desde,
                  variable='energia_intervalo', fuente=energy['fuente'].iloc[0], naturaleza='sintetico')
    before=prepare(read(path,READ,prior))
    def complete(df, start):
        if df.empty or set(df.unidad)!={'kWh'}: return None
        df=df.assign(slot=((df.fecha_utc-pd.Timestamp(start)).dt.total_seconds()/3600))
        if df.slot.mod(1).ne(0).any(): return None
        sizes=df.groupby(['zona','sensor_id']).slot.agg(['size','nunique','min','max'])
        hours=int(seconds/3600)
        if not ((sizes['size']==hours)&(sizes['nunique']==hours)&(sizes['min']==0)&(sizes['max']==hours-1)).all():return None
        return set(sizes.index)
    a,b=complete(energy,filters.desde),complete(before,prior.desde)
    if a and a==b: return before.valor.sum()
    return None


def summarize(frame, events, alerts, incidents, filters, catalog_values=None, previous=None):
    frame=prepare(frame)
    dims=['zona','variable','unidad','fuente','naturaleza']
    frame['periodo']=frame.fecha_utc.dt.floor('D')
    frame['hora_utc']=frame.fecha_utc.dt.hour
    totals=grouped(frame,dims[1:]); daily=grouped(frame,['periodo',*dims])
    daily.sort(key=lambda x: x['periodo'],reverse=True)
    hourly=grouped(frame[frame.variable.isin(['vehiculos','energia_intervalo'])],['hora_utc',*dims])
    points=counted(frame.dropna(subset=['latitud','longitud']),['zona','latitud','longitud','fuente','naturaleza'])
    points.sort(key=lambda x:x['cantidad'],reverse=True)
    distribution=counted(frame,['tipo','fuente','naturaleza']); distribution.sort(key=lambda x:x['cantidad'],reverse=True)
    values=dict(catalog_values or {}); origin={key:'PostgreSQL · catálogo' for key in values}
    for variable,unit in CHART_VARIABLES.items():
        matches=[r for r in totals if r['variable']==variable and r['unidad']==unit]
        if len(matches)!=1: continue # No combinar una fuente real y otra simulada.
        row=matches[0]; value=row['suma'] if variable in ('vehiculos','energia_intervalo') else row['suma']/row['cantidad']
        values[variable]=value; origin[variable]=f"{ENGINE} · {row['fuente']} · {row['naturaleza']}"
        if variable=='energia_intervalo':
            energy=frame[(frame.variable==variable)&(frame.fuente==row['fuente'])&(frame.unidad==unit)]
            hours=energy.fecha_utc.dt.floor('h').nunique(); zones=energy.zona.nunique()
            values.update(energia_zona=value/zones if zones else None,energia_hora=value/hours if hours else None,
                          pico=row['maximo'],variacion=relative_change(value,previous))
            for k in ('energia_zona','energia_hora','pico','variacion'):origin[k]=origin[variable]
    # Alertas e incidentes son colecciones diferentes: no contar eventos como alertas.
    def count_unique(data, col): return data[col].nunique() if col in data else 0
    if not frame.empty:
        # Si hay filtro por tipo/variable, restringir por sensores de esa selección.
        if filters.tipo or filters.variable:
            sensors=set(frame.sensor_id)
            alerts=alerts[alerts.sensor_id.isin(sensors)];incidents=incidents[incidents.sensor_id.isin(sensors)]
        nature=frame.naturaleza.unique()
        if len(nature)==1:
            if 'sintetico' in alerts: alerts=alerts[alerts.sintetico.eq(nature[0]=='sintetico')]
            if 'sintetico' in incidents: incidents=incidents[incidents.sintetico.eq(nature[0]=='sintetico')]
            values['alertas']=count_unique(alerts,'alerta_id')
            values['ambientales']=count_unique(alerts[alerts.variable.isin(ENVIRONMENT)],'alerta_id')
            values['incidentes']=count_unique(incidents[incidents.categoria.fillna('').astype(str).str.casefold().isin(['movilidad','trafico','tráfico'])],'incidente_id')
            for k in ('alertas','ambientales','incidentes'):origin[k]=f'{ENGINE} · colecciones separadas · {nature[0]}'
            values['mediciones']=len(frame)
    begin,end=(frame.fecha_utc.min(),frame.fecha_utc.max()) if not frame.empty else (None,None)
    if begin is not None and 'mediciones' in values:
        values.update(_rates(values['mediciones'],(end-begin).total_seconds()))
    return dict(engine=ENGINE, values=values, provenance=origin, periodo=(begin,end),canonical=True,
        series=daily[:3500],totals=totals,map=points[:1000],distribution=distribution[:24],hourly=hourly,readings=[],
        truncated=len(daily)>3500,map_truncated=len(points)>1000,distribution_truncated=len(distribution)>24)


def scan_rows(path, columns, filters):
    """Arrow limita cada lote; nunca materializa todas las lecturas en pandas."""
    import pyarrow.dataset as ds
    expression = None
    def add(term):
        nonlocal expression
        expression = term if expression is None else expression & term
    for name, column in {'zona':'zona_id','tipo':'tipo_sensor','variable':'variable','fuente':'fuente'}.items():
        if column in columns and getattr(filters,name) is not None:
            add(ds.field(column)==getattr(filters,name))
    if filters.desde is not None: add(ds.field('fecha_utc')>=filters.desde)
    if filters.hasta is not None: add(ds.field('fecha_utc')<filters.hasta)
    if filters.naturaleza == 'desconocido': return
    if filters.naturaleza is not None: add(ds.field('sintetico')==(filters.naturaleza=='sintetico'))
    scanner=ds.dataset(path,format='parquet').scanner(columns=columns,filter=expression,batch_size=8192,use_threads=False)
    for batch in scanner.to_batches():
        yield from batch.to_pylist()


def overview(config, filters):
    from collections import Counter
    folder=root(config)
    groups={};daily={};hourly={};points=Counter();distribution=Counter()
    count=0;begin=end=None;sensors=set();natures=set();energy_rows=[]
    dims=['zona','variable','unidad','fuente','naturaleza']
    def accumulate(target,key,value):
        if key not in target: target[key]={'cantidad':0,'suma':Decimal(0),'maximo':value}
        item=target[key];item['cantidad']+=1;item['suma']+=value;item['maximo']=max(item['maximo'],value)
    for r in scan_rows(folder/'lecturas',READ,filters):
        count+=1;t=r['fecha_utc'];nat='sintetico' if r['sintetico'] else 'real';value=r['valor']
        begin=min(begin,t) if begin else t;end=max(end,t) if end else t
        sensors.add(r['sensor_id']);natures.add(nat)
        key=(r['zona_id'],r['variable'],r['unidad'],r['fuente'],nat)
        accumulate(groups,key[1:],value)
        accumulate(daily,(t.replace(hour=0,minute=0,second=0,microsecond=0),*key),value)
        if r['variable'] in ('vehiculos','energia_intervalo'):accumulate(hourly,(t.hour,*key),value)
        if r['latitud'] is not None and r['longitud'] is not None:points[(r['zona_id'],r['latitud'],r['longitud'],r['fuente'],nat)]+=1
        distribution[(r['tipo_sensor'],r['fuente'],nat)]+=1
        if r['variable']=='energia_intervalo':
            if len(energy_rows)>=100_000:raise NoCoverage('Acota el período de energía a menos de 100.000 observaciones para validar cobertura.')
            energy_rows.append(r)
    def records(data,keys): return [dict(zip(keys,key))|value for key,value in data.items()]
    totals=records(groups,dims[1:]);series=records(daily,['periodo',*dims]);series.sort(key=lambda r:(r['periodo'],r['zona'],r['variable'],r['fuente'],r['naturaleza']),reverse=True)
    def counts(data,keys):return [dict(zip(keys,k),cantidad=v) for k,v in sorted(data.items(),key=lambda item:(-item[1],tuple(str(x) for x in item[0])))]
    keys=['sensor_id','zona_id','fecha_utc','fuente','sintetico']
    alerts=read(folder/'alertas',keys+['alerta_id','variable'],filters)
    incidents=read(folder/'incidentes',keys+['incidente_id','categoria'],filters)
    if filters.tipo or filters.variable:
        alerts=alerts[alerts.sensor_id.isin(sensors)];incidents=incidents[incidents.sensor_id.isin(sensors)]
    try:cv=catalog(config,filters)
    except (Unavailable,postgres.PostgresError):cv=None
    values=dict(cv or {})
    catalog_without_coverage=bool(count and cv is not None and cv['sensores']==0)
    if catalog_without_coverage:
        values.pop('activos',None);values.pop('inactivos',None)
    origin={key:'PostgreSQL · catálogo' for key in values}
    for variable,unit in CHART_VARIABLES.items():
        matches=[r for r in totals if r['variable']==variable and r['unidad']==unit]
        if len(matches)!=1:continue
        row=matches[0];value=row['suma'] if variable in ('vehiculos','energia_intervalo') else row['suma']/row['cantidad']
        values[variable]=value;origin[variable]=f"{ENGINE} · {row['fuente']} · {row['naturaleza']}"
        if variable=='energia_intervalo':
            energy=prepare(pd.DataFrame(energy_rows,columns=READ))
            hours=energy.fecha_utc.dt.floor('h').nunique();zones=energy.zona.nunique()
            previous=previous_energy(folder/'lecturas',filters,energy)
            values.update(energia_zona=value/zones if zones else None,energia_hora=value/hours if hours else None,pico=row['maximo'],variacion=relative_change(value,previous))
            for k in ('energia_zona','energia_hora','pico','variacion'):origin[k]=origin[variable]
    if count:
        values.update(mediciones=count,alertas=alerts.alerta_id.nunique(),
            ambientales=alerts[alerts.variable.isin(ENVIRONMENT)].alerta_id.nunique(),
            incidentes=incidents[incidents.categoria.fillna('').astype(str).str.casefold().isin(['movilidad','trafico','tráfico'])].incidente_id.nunique())
        for k in ('mediciones','alertas','ambientales','incidentes'):origin[k]=f'{ENGINE} · población filtrada · '+', '.join(sorted(natures))
        values.update(_rates(count,(end-begin).total_seconds()))
    map_rows=counts(points,['zona','latitud','longitud','fuente','naturaleza']);dist=counts(distribution,['tipo','fuente','naturaleza'])
    result=dict(engine=ENGINE,values=values,provenance=origin,periodo=(begin,end),canonical=True,
        series=series[:3500],totals=totals,map=map_rows[:1000],distribution=dist[:24],hourly=records(hourly,['hora_utc',*dims]),readings=[],
        truncated=len(series)>3500,map_truncated=len(map_rows)>1000,distribution_truncated=len(dist)>24)
    if cv is None:result['message']='Indicadores de lecturas disponibles. Catálogo PostgreSQL no conectado: estados activo/inactivo sin cobertura.'
    elif catalog_without_coverage:result['message']='Hay observaciones sin cobertura del catálogo PostgreSQL seleccionado; estados activo/inactivo desconocidos.'
    return result


def observation_volume(filters, config, grain):
    from collections import Counter
    if grain not in {'day','hour','minute'}:raise ValueError('Granularidad inválida')
    maximum_days={'minute':7,'hour':31}.get(grain)
    if maximum_days and (not filters.desde or not filters.hasta or filters.hasta-filters.desde>timedelta(days=maximum_days)):
        raise NoCoverage(f'Selecciona un período de hasta {maximum_days} días.')
    counts=Counter()
    for r in scan_rows(root(config)/'lecturas',['fecha_utc','zona_id','tipo_sensor','variable','fuente','sintetico'],filters):
        t=r['fecha_utc'].replace(second=0,microsecond=0)
        if grain in {'day','hour'}:t=t.replace(minute=0)
        if grain=='day':t=t.replace(hour=0)
        counts[(t,r['fuente'],'sintetico' if r['sintetico'] else 'real')]+=1
    ordered=sorted(counts,reverse=True)
    return [dict(periodo=k[0],fuente=k[1],naturaleza=k[2],cantidad=counts[k]) for k in ordered[:1000]],len(ordered)>1000
