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


def overview(config, filters):
    folder=root(config)
    frame=read(folder/'lecturas',READ,filters)
    keys=['sensor_id','zona_id','fecha_utc','fuente','sintetico']
    events=read(folder/'eventos',keys+['evento_id','categoria'],filters)
    alerts=read(folder/'alertas',keys+['alerta_id','variable'],filters)
    incidents=read(folder/'incidentes',keys+['incidente_id','categoria'],filters)
    energy=prepare(frame[frame.variable=='energia_intervalo'])
    previous=None
    if not energy.empty and energy.fuente.nunique()==1 and energy.sintetico.eq(True).all():
        previous=previous_energy(folder/'lecturas',filters,energy)
    try: cv=catalog(config,filters)
    except (Unavailable, postgres.PostgresError): cv=None
    result=summarize(frame,events,alerts,incidents,filters,cv,previous)
    if cv is None: result['message']='Indicadores de lecturas disponibles. Catálogo PostgreSQL no conectado: estados activo/inactivo sin cobertura.'
    return result


def observation_volume(filters, config, grain):
    if grain not in {'day','hour','minute'}: raise ValueError('Granularidad inválida')
    maximum_days={'minute':7,'hour':31}.get(grain)
    if maximum_days and (not filters.desde or not filters.hasta or filters.hasta-filters.desde>timedelta(days=maximum_days)):
        raise NoCoverage(f'Selecciona un período de hasta {maximum_days} días.')
    frame=prepare(read(root(config)/'lecturas',READ,filters))
    frame['periodo']=frame.fecha_utc.dt.floor({'day':'D','hour':'h','minute':'min'}[grain])
    rows=counted(frame,['periodo','fuente','naturaleza']);rows.sort(key=lambda r:r['periodo'],reverse=True)
    return rows[:1000],len(rows)>1000
