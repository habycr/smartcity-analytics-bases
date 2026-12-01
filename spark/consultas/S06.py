"""S06: variaciones y media móvil sobre períodos calendario consecutivos."""

from pyspark.sql import DataFrame, Window, functions as F

from spark.consultas.S03 import evolucion_temporal


def tendencias_temporales(
    lecturas: DataFrame, *, granularidad="dia", ventana_periodos=3,
    desde=None, hasta=None, zona_id=None, variable=None, sintetico=None, tipo_sensor=None,
) -> DataFrame:
    """Reutiliza S03; no rellena huecos ni usa datos previos al filtro.

    Variaciones solo entre períodos calendario contiguos. La media móvil es
    no ponderada entre medias de períodos y requiere una ventana completa y
    consecutiva. Expone cobertura y cantidad de lecturas de esa ventana.
    """
    if type(ventana_periodos) is not int or ventana_periodos < 1:
        raise ValueError("ventana_periodos debe ser entero >= 1")
    serie = evolucion_temporal(lecturas, granularidad=granularidad, desde=desde, hasta=hasta,
                              zona_id=zona_id, variable=variable, sintetico=sintetico, tipo_sensor=tipo_sensor)
    unidad = {"hora": "HOUR", "dia": "DAY", "mes": "MONTH"}[granularidad]
    claves = ["zona_id", "tipo_sensor", "variable", "unidad", "fuente", "sintetico"]
    orden = Window.partitionBy(*claves).orderBy("periodo_inicio")
    movil = orden.rowsBetween(1 - ventana_periodos, 0)
    cobertura = Window.partitionBy(*claves)
    salida = (serie.withColumn("periodo_anterior", F.lag("periodo_inicio").over(orden))
              .withColumn("valor_anterior", F.lag("valor_promedio").over(orden)))
    consecutivo = F.col("periodo_anterior") == F.timestamp_add(unidad, F.lit(-1), F.col("periodo_inicio"))
    salida = (salida.withColumn("periodos_consecutivos", consecutivo)
              .withColumn("variacion_absoluta", F.when(consecutivo, F.col("valor_promedio") - F.col("valor_anterior")))
              .withColumn("variacion_porcentual", F.when(consecutivo & (F.col("valor_anterior") != 0),
                  (F.col("variacion_absoluta") / F.col("valor_anterior")) * F.lit(100)).cast("decimal(38,10)"))
              .withColumn("periodos_ventana", F.count(F.lit(1)).over(movil))
              .withColumn("inicio_ventana", F.min("periodo_inicio").over(movil))
              .withColumn("cantidad_lecturas_ventana", F.sum("cantidad_lecturas").over(movil)))
    completa = ((F.col("periodos_ventana") == ventana_periodos) &
                (F.col("inicio_ventana") == F.timestamp_add(unidad, F.lit(1 - ventana_periodos), F.col("periodo_inicio"))))
    return (salida.withColumn("ventana_completa", completa)
            .withColumn("promedio_movil", F.when(completa, F.avg("valor_promedio").over(movil)))
            .withColumn("cobertura_inicio", F.min("periodo_inicio").over(cobertura))
            .withColumn("cobertura_fin", F.max("periodo_inicio").over(cobertura))
            .withColumn("periodos_observados", F.count(F.lit(1)).over(cobertura))
            .withColumn("granularidad", F.lit(granularidad))
            .withColumn("ventana_periodos", F.lit(ventana_periodos))
            .orderBy("periodo_inicio", *claves))
