"""Distribución geográfica de eventos; no cuenta alertas/incidentes como eventos."""
from pyspark.sql import functions as F
from spark.consultas.S01 import instante_utc
from spark.contrato import exigir_utc

def filtrar_eventos(df,*,desde=None,hasta=None,zona_id=None,sintetico=None,fuente=None):
    exigir_utc(df);d,h=instante_utc(desde),instante_utc(hasta)
    if d is not None and h is not None and d>=h:raise ValueError('Período inválido')
    for col,value in [('zona_id',zona_id),('sintetico',sintetico),('fuente',fuente)]:
        if value is not None:df=df.where(F.col(col)==F.lit(value))
    if d is not None:df=df.where(F.col('fecha_utc')>=F.lit(d))
    if h is not None:df=df.where(F.col('fecha_utc')<F.lit(h))
    return df

def distribucion_geografica(eventos,**filtros):
    df=filtrar_eventos(eventos,**filtros)
    for k in ('latitud','longitud'):
        if k not in df.columns:df=df.withColumn(k,F.lit(None).cast('decimal(9,6)'))
    return df.groupBy('zona_id','latitud','longitud','fuente','sintetico').agg(F.countDistinct('evento_id').alias('cantidad_eventos')).orderBy(F.desc('cantidad_eventos'),'zona_id')
