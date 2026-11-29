"""S09: comparación sobre celdas mes/día/hora UTC comunes a dos años."""
from pyspark.sql import DataFrame, functions as F

from spark.consultas.S07 import _seleccionar


def comparacion_anual(
    lecturas: DataFrame, *, anio_base: int, anio_comparacion: int, perfil="mes", min_celdas=1,
    zona_id=None, variable=None, sintetico=None, tipo_sensor=None,
) -> DataFrame:
    """Compara medias de celdas horarias HOMÓLOGAS, no promedios anuales globales.

    perfil=mes agrupa por mes; perfil=hora por mes y hora UTC del día, alineando
    también día del mes. Cada celda común pesa igual. Reporta disponibilidad,
    conteos y cobertura frente a todas las horas/días calendario esperados.
    Meses sin pareja conservan cobertura y NULL en los indicadores comparados.
    """
    for nombre, valor in (("anio_base", anio_base), ("anio_comparacion", anio_comparacion)):
        if type(valor) is not int or not 1 <= valor <= 9999:
            raise ValueError(f"{nombre} debe ser entero entre 1 y 9999")
    if anio_base >= anio_comparacion:
        raise ValueError("anio_base debe ser anterior a anio_comparacion")
    if not isinstance(perfil, str) or perfil not in ("mes", "hora"):
        raise ValueError("perfil debe ser mes o hora")
    if type(min_celdas) is not int or min_celdas < 1:
        raise ValueError("min_celdas debe ser entero >= 1")
    df = _seleccionar(lecturas, zona_id=zona_id, variable=variable,
                     sintetico=sintetico, tipo_sensor=tipo_sensor)
    serie = ["zona_id", "tipo_sensor", "variable", "unidad", "fuente", "sintetico"]
    df = (df.withColumn("_anio", F.year("fecha_utc")).where(F.col("_anio").isin(anio_base, anio_comparacion))
          .withColumn("mes", F.month("fecha_utc")).withColumn("_dia", F.dayofmonth("fecha_utc"))
          .withColumn("_hora", F.hour("fecha_utc")))
    celdas = df.groupBy(*serie, "_anio", "mes", "_dia", "_hora").agg(
        F.avg("valor").alias("_valor"), F.count(F.lit(1)).alias("_lecturas"),
        F.min("fecha_utc").alias("_inicio"), F.max("fecha_utc").alias("_fin"))
    celdas = celdas.withColumn("hora", F.lit(-1) if perfil == "mes" else F.col("_hora"))
    claves = [*serie, "mes", "hora"]
    lados, catalogos = [], []
    for lado, anio in (("base", anio_base), ("comparacion", anio_comparacion)):
        datos = celdas.where(F.col("_anio") == anio)
        catalogos.append(datos.groupBy(*claves).agg(
            F.count(F.lit(1)).alias(f"celdas_{lado}"), F.countDistinct("_dia").alias(f"dias_{lado}"),
            F.sum("_lecturas").alias(f"lecturas_totales_{lado}"),
            F.min("_inicio").alias(f"primer_instante_{lado}"), F.max("_fin").alias(f"ultimo_instante_{lado}")))
        lados.append(datos.select(*claves, "_dia", "_hora", F.col("_valor").alias(f"_v_{lado}"),
                                  F.col("_lecturas").alias(f"_n_{lado}")))
    pares = lados[0].join(lados[1], [*claves, "_dia", "_hora"], "inner")
    comunes = pares.groupBy(*claves).agg(
        F.count(F.lit(1)).alias("cantidad_celdas_comunes"), F.countDistinct("_dia").alias("dias_comunes"),
        F.avg("_v_base").alias("_promedio_base"), F.avg("_v_comparacion").alias("_promedio_comparacion"),
        F.sum("_n_base").alias("cantidad_lecturas_base"), F.sum("_n_comparacion").alias("cantidad_lecturas_comparacion"))
    salida = catalogos[0].join(catalogos[1], claves, "full").join(comunes, claves, "left")
    for columna in ("celdas_base", "celdas_comparacion", "dias_base", "dias_comparacion",
                    "lecturas_totales_base", "lecturas_totales_comparacion", "cantidad_celdas_comunes",
                    "dias_comunes", "cantidad_lecturas_base", "cantidad_lecturas_comparacion"):
        salida = salida.withColumn(columna, F.coalesce(F.col(columna), F.lit(0).cast("long")))
    for lado, anio in (("base", anio_base), ("comparacion", anio_comparacion)):
        esperadas = F.dayofmonth(F.last_day(F.make_date(F.lit(anio), F.col("mes"), F.lit(1))))
        if perfil == "mes":
            esperadas = esperadas * F.lit(24)
        salida = salida.withColumn(f"celdas_esperadas_{lado}", esperadas).withColumn(
            f"cobertura_coincidente_{lado}", F.col("cantidad_celdas_comunes") / esperadas)
    comparable = F.col("cantidad_celdas_comunes") >= min_celdas
    completa = ((F.col("cantidad_celdas_comunes") == F.col("celdas_esperadas_base")) &
                (F.col("cantidad_celdas_comunes") == F.col("celdas_esperadas_comparacion")))
    salida = (salida.withColumn("comparable", comparable)
              .withColumn("promedio_base", F.when(comparable, F.col("_promedio_base")))
              .withColumn("promedio_comparacion", F.when(comparable, F.col("_promedio_comparacion"))))
    return (salida.withColumn("variacion_absoluta", F.col("promedio_comparacion") - F.col("promedio_base"))
            .withColumn("variacion_porcentual", F.when(comparable & (F.col("promedio_base") != 0),
                F.col("variacion_absoluta") / F.col("promedio_base") * F.lit(100)).cast("decimal(38,10)"))
            .withColumn("estado", F.when(F.col("celdas_base") == 0, "sin_anio_base")
                        .when(F.col("celdas_comparacion") == 0, "sin_anio_comparacion")
                        .when(F.col("cantidad_celdas_comunes") == 0, "sin_celdas_comunes")
                        .when(~comparable, "cobertura_insuficiente").when(completa, "completa").otherwise("parcial"))
            .withColumn("anio_base", F.lit(anio_base)).withColumn("anio_comparacion", F.lit(anio_comparacion))
            .withColumn("perfil", F.lit(perfil)).withColumn("min_celdas", F.lit(min_celdas))
            .withColumn("hora", F.when(F.col("hora") >= 0, F.col("hora")))
            .drop("_promedio_base", "_promedio_comparacion").orderBy("mes", "hora", *serie))
