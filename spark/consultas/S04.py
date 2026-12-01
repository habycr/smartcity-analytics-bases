"""S04: Pearson entre medias de períodos UTC emparejados sin cruces de fuente."""

from pyspark.sql import DataFrame, Window, functions as F

from spark.consultas.S03 import evolucion_temporal


def correlacion_variables(
    lecturas: DataFrame, *, variable_x: str, variable_y: str, granularidad="dia",
    desde=None, hasta=None, zona_id=None, sintetico=None,
    unidad_x=None, unidad_y=None, tipo_sensor_x=None, tipo_sensor_y=None, min_pares=3,
) -> DataFrame:
    """Un par = dos medias de la misma zona/período/fuente/naturaleza.

    Exige una unidad y un tipo por variable en cada zona/fuente/naturaleza.
    Si hay ambigüedad, seleccionar unidad/tipo explícitamente. Los duplicados
    pesan en la media previa; nunca multiplican los pares del join.
    Conserva filas de cobertura sin correlación calculable y estados explícitos.
    Pearson usa double sobre diferencias centradas en decimal; no es causalidad.
    """
    for nombre, valor in (("variable_x", variable_x), ("variable_y", variable_y),
                          ("unidad_x", unidad_x), ("unidad_y", unidad_y),
                          ("tipo_sensor_x", tipo_sensor_x), ("tipo_sensor_y", tipo_sensor_y)):
        if (nombre.startswith("variable") or valor is not None) and (
            not isinstance(valor, str) or not valor.strip()
        ):
            raise ValueError(f"{nombre} debe ser una cadena no vacía")
    if variable_x == variable_y:
        raise ValueError("variable_x y variable_y deben ser diferentes")
    if type(min_pares) is not int or min_pares < 2:
        raise ValueError("min_pares debe ser entero >= 2")
    serie = evolucion_temporal(lecturas, granularidad=granularidad, desde=desde, hasta=hasta,
                              zona_id=zona_id, sintetico=sintetico)
    claves = ["zona_id", "fuente", "sintetico"]
    lados = []
    for lado, variable, unidad, tipo in (("x", variable_x, unidad_x, tipo_sensor_x),
                                        ("y", variable_y, unidad_y, tipo_sensor_y)):
        df = serie.where(F.col("variable") == variable)
        if unidad is not None:
            df = df.where(F.col("unidad") == unidad)
        if tipo is not None:
            df = df.where(F.col("tipo_sensor") == tipo)
        lados.append(df.withColumn("_lado", F.lit(lado)))
    ambiguas = lados[0].unionByName(lados[1]).groupBy(*claves, "_lado").agg(
        F.countDistinct(F.struct("unidad", "tipo_sensor")).alias("_series"))
    if ambiguas.where(F.col("_series") > 1).limit(1).count():
        raise ValueError("Serie ambigua: seleccionar unidad_x/y y tipo_sensor_x/y coherentes")

    catalogos = []
    for lado, df in zip(("x", "y"), lados):
        catalogos.append(df.groupBy(*claves).agg(
            F.first("unidad").alias(f"unidad_{lado}"),
            F.first("tipo_sensor").alias(f"tipo_sensor_{lado}"),
            F.count(F.lit(1)).alias(f"periodos_{lado}"),
            F.sum("cantidad_lecturas").alias(f"cantidad_lecturas_{lado}"),
            F.min("periodo_inicio").alias(f"primer_periodo_{lado}"),
            F.max("periodo_inicio").alias(f"ultimo_periodo_{lado}"),
        ))
    # first() es determinista en significado: la acción anterior exige un único valor.
    catalogo = catalogos[0].join(catalogos[1], claves, "full")
    x = lados[0].select(*claves, "periodo_inicio", F.col("valor_promedio").alias("_x"))
    y = lados[1].select(*claves, "periodo_inicio", F.col("valor_promedio").alias("_y"))
    pares = x.join(y, [*claves, "periodo_inicio"], "inner")
    ventana = Window.partitionBy(*claves)
    pares = pares.withColumn("_media_x", F.avg("_x").over(ventana)).withColumn(
        "_media_y", F.avg("_y").over(ventana))
    # Evitar evaluar corr sobre varianza cero: en modo ANSI puede dividir por cero.
    pares = pares.withColumn("_calcular", (F.count(F.lit(1)).over(ventana) >= min_pares) &
        (F.max("_x").over(ventana) > F.min("_x").over(ventana)) &
        (F.max("_y").over(ventana) > F.min("_y").over(ventana)))
    resumen = pares.groupBy(*claves).agg(
        F.count(F.lit(1)).alias("cantidad_pares"),
        F.min("periodo_inicio").alias("primer_periodo_comun"),
        F.max("periodo_inicio").alias("ultimo_periodo_comun"),
        F.min("_x").alias("_min_x"), F.max("_x").alias("_max_x"),
        F.min("_y").alias("_min_y"), F.max("_y").alias("_max_y"),
        F.corr(F.when(F.col("_calcular"), (F.col("_x") - F.col("_media_x")).cast("double")),
               F.when(F.col("_calcular"), (F.col("_y") - F.col("_media_y")).cast("double"))).alias("_r"),
    )
    salida = catalogo.join(resumen, claves, "left")
    for columna in ("cantidad_pares", "periodos_x", "periodos_y", "cantidad_lecturas_x", "cantidad_lecturas_y"):
        salida = salida.withColumn(columna, F.coalesce(F.col(columna), F.lit(0).cast("long")))
    salida = salida.withColumn("estado",
        F.when(F.col("unidad_x").isNull() | F.col("unidad_y").isNull(), "variable_ausente")
        .when(F.col("cantidad_pares") == 0, "sin_pares")
        .when(F.col("cantidad_pares") < min_pares, "muestra_insuficiente")
        .when((F.col("_min_x") == F.col("_max_x")) | (F.col("_min_y") == F.col("_max_y")), "serie_constante")
        .when(F.col("_r").isNull() | F.isnan("_r"), "no_calculable")
        .otherwise("calculada"))
    return (salida.withColumn("correlacion_pearson", F.when(F.col("estado") == "calculada", F.col("_r")))
            .withColumn("variable_x", F.lit(variable_x)).withColumn("variable_y", F.lit(variable_y))
            .withColumn("granularidad", F.lit(granularidad)).withColumn("min_pares", F.lit(min_pares))
            .drop("_min_x", "_max_x", "_min_y", "_max_y", "_r").orderBy(*claves))
