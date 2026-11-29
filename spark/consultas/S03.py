"""S03: evolución temporal por períodos calendario UTC observados."""

from datetime import datetime

from pyspark.sql import DataFrame, functions as F

from spark.contrato import validar_lecturas
from spark.consultas.S01 import instante_utc


def evolucion_temporal(
    lecturas: DataFrame,
    *,
    granularidad: str = "dia",
    desde: str | datetime | None = None,
    hasta: str | datetime | None = None,
    zona_id: str | None = None,
    variable: str | None = None,
    sintetico: bool | None = None,
    tipo_sensor: str | None = None,
) -> DataFrame:
    """Cuenta y resume lecturas por hora, día o mes UTC.

    Filtros opcionales combinados con AND; fechas [desde, hasta). La serie
    se identifica por zona, tipo, variable, unidad, fuente y sintetico.
    Cada fila pesa igual, incluidos duplicados; no se rellenan períodos.
    AVG conserva su tipo nativo decimal(22,10); MIN/MAX, decimal(18,6).
    Véase docs/analisis_spark.md para precisión y períodos parciales.

    Valida parámetros y toda la entrada antes de filtrar (una acción Spark).
    Las transformaciones restantes son perezosas. No crea sesiones ni lee
    archivos, no modifica la configuración de la sesión recibida.
    """
    unidades_temporales = {"hora": "hour", "dia": "day", "mes": "month"}
    if not isinstance(granularidad, str) or granularidad not in unidades_temporales:
        raise ValueError("granularidad debe ser hora, dia o mes")
    desde, hasta = instante_utc(desde), instante_utc(hasta)
    if desde is not None and hasta is not None and desde >= hasta:
        raise ValueError("desde debe ser anterior a hasta")
    for nombre, valor in (("zona_id", zona_id), ("variable", variable), ("tipo_sensor", tipo_sensor)):
        if valor is not None and (not isinstance(valor, str) or not valor.strip()):
            raise ValueError(f"{nombre} debe ser una cadena no vacía")
    if sintetico is not None and type(sintetico) is not bool:
        raise ValueError("sintetico debe ser bool o None")

    validar_lecturas(lecturas)
    seleccion = lecturas
    if desde is not None:
        seleccion = seleccion.where(F.col("fecha_utc") >= F.lit(desde))
    if hasta is not None:
        seleccion = seleccion.where(F.col("fecha_utc") < F.lit(hasta))
    for nombre, valor in (("zona_id", zona_id), ("variable", variable),
                          ("tipo_sensor", tipo_sensor), ("sintetico", sintetico)):
        if valor is not None:
            seleccion = seleccion.where(F.col(nombre) == F.lit(valor))

    claves = ["periodo_inicio", "zona_id", "tipo_sensor", "variable", "unidad", "fuente", "sintetico"]
    return (
        seleccion.withColumn("periodo_inicio", F.date_trunc(unidades_temporales[granularidad], "fecha_utc"))
        .groupBy(*claves)
        .agg(
            F.count(F.lit(1)).alias("cantidad_lecturas"),
            F.avg("valor").alias("valor_promedio"),
            F.min("valor").alias("valor_minimo"),
            F.max("valor").alias("valor_maximo"),
        )
        .orderBy(*claves)
    )
