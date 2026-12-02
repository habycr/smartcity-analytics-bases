"""Agrupación descriptiva por categoría y severidad de eventos."""
from pyspark.sql import functions as F
from spark.consultas.S02 import filtrar_eventos

def agrupamiento_categorias(eventos,**filtros):
    df=filtrar_eventos(eventos,**filtros)
    return df.groupBy('categoria','severidad','fuente','sintetico').agg(F.countDistinct('evento_id').alias('cantidad_eventos'),F.countDistinct('zona_id').alias('cantidad_zonas')).orderBy(F.desc('cantidad_eventos'),'categoria','severidad','fuente','sintetico')
