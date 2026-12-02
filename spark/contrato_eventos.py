"""Validación del contrato curated de eventos; no repara ni elimina filas."""
from functools import reduce
from operator import or_
from pyspark.sql import functions as F, types as T
from spark.contrato import exigir_utc

REQUIRED = {'evento_id': T.StringType(), 'sensor_id': T.StringType(),
            'zona_id': T.StringType(), 'categoria': T.StringType(),
            'severidad': T.StringType(), 'fecha_utc': T.TimestampType(),
            'fuente': T.StringType(), 'sintetico': T.BooleanType()}

def validar_eventos(df):
    exigir_utc(df)
    if len(df.columns) != len(set(df.columns)):
        raise ValueError('Columnas de eventos repetidas')
    for name, kind in REQUIRED.items():
        if name not in df.columns or df.schema[name].dataType != kind:
            raise ValueError('Columna requerida o tipo incorrecto: '+name)
    invalid = [F.col(k).isNull() for k in REQUIRED]
    invalid += [F.length(F.trim(k)) == 0 for k,t in REQUIRED.items() if isinstance(t,T.StringType)]
    coords = {'latitud','longitud'} & set(df.columns)
    if coords and coords != {'latitud','longitud'}:
        raise ValueError('Se requieren ambas columnas de coordenadas o ninguna')
    if coords:
        for k, bound in [('latitud',90),('longitud',180)]:
            if df.schema[k].dataType != T.DecimalType(9,6):
                raise ValueError('Tipo de coordenada incorrecto: '+k)
            invalid.append(F.abs(F.col(k)) > bound)
        invalid.append(F.col('latitud').isNull() != F.col('longitud').isNull())
    if df.where(reduce(or_,invalid)).limit(1).count():
        raise ValueError('Evento inválido: nulos, vacíos o coordenadas fuera de rango')
    if df.groupBy('evento_id').count().where('count > 1').limit(1).count():
        raise ValueError('evento_id duplicado; resolver en ETL, no en análisis')
