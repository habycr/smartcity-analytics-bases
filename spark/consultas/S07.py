"""S07: Z-score interno reproducible; identifica candidatos sin crear alertas."""
import math
from decimal import Decimal

from pyspark.sql import DataFrame, Window, functions as F

from spark.contrato import ESQUEMA_LECTURAS, validar_lecturas
from spark.consultas.S01 import instante_utc


def _seleccionar(lecturas, *, desde=None, hasta=None, zona_id=None, variable=None,
                 sintetico=None, tipo_sensor=None):
    """Filtro de lecturas sin agregación, compartido por S07 y S09."""
    desde, hasta = instante_utc(desde), instante_utc(hasta)
    if desde is not None and hasta is not None and desde >= hasta:
        raise ValueError("desde debe ser anterior a hasta")
    for nombre, valor in (("zona_id", zona_id), ("variable", variable), ("tipo_sensor", tipo_sensor)):
        if valor is not None and (not isinstance(valor, str) or not valor.strip()):
            raise ValueError(f"{nombre} debe ser una cadena no vacía")
    if sintetico is not None and type(sintetico) is not bool:
        raise ValueError("sintetico debe ser bool o None")
    validar_lecturas(lecturas)
    df = lecturas.select(*ESQUEMA_LECTURAS.names)
    if desde is not None:
        df = df.where(F.col("fecha_utc") >= F.lit(desde))
    if hasta is not None:
        df = df.where(F.col("fecha_utc") < F.lit(hasta))
    for nombre, valor in (("zona_id", zona_id), ("variable", variable),
                          ("tipo_sensor", tipo_sensor), ("sintetico", sintetico)):
        if valor is not None:
            df = df.where(F.col(nombre) == F.lit(valor))
    return df


def detectar_anomalias(
    lecturas: DataFrame, *, umbral_z=3.0, min_observaciones=3,
    desde=None, hasta=None, zona_id=None, variable=None, sintetico=None, tipo_sensor=None,
) -> DataFrame:
    """Retiene cada lectura; abs(z)>=umbral. Clasificación NULL si indefinida.

    Línea base interna sobre TODAS las filas seleccionadas de cada grupo,
    incluida la candidata y los duplicados. No es un detector causal/en línea.
    El centrado decimal previo conserva diferencias pequeñas de grandes valores;
    desviación muestral y Z-score usan double explícitamente.
    """
    if (isinstance(umbral_z, bool) or not isinstance(umbral_z, (int, float, Decimal))
            or not math.isfinite(float(umbral_z)) or umbral_z <= 0):
        raise ValueError("umbral_z debe ser numérico, finito y positivo")
    if type(min_observaciones) is not int or min_observaciones < 2:
        raise ValueError("min_observaciones debe ser entero >= 2")
    df = _seleccionar(lecturas, desde=desde, hasta=hasta, zona_id=zona_id,
                     variable=variable, sintetico=sintetico, tipo_sensor=tipo_sensor)
    claves = ["sensor_id", "zona_id", "tipo_sensor", "variable", "unidad", "fuente", "sintetico"]
    grupo = Window.partitionBy(*claves)
    df = (df.withColumn("cantidad_observaciones", F.count(F.lit(1)).over(grupo))
          .withColumn("media_grupo", F.avg("valor").over(grupo)))
    df = df.withColumn("_centrado", (F.col("valor") - F.col("media_grupo")).cast("double"))
    df = df.withColumn("desviacion_estandar", F.stddev_samp(
        F.when(F.col("cantidad_observaciones") >= 2, F.col("_centrado"))).over(grupo))
    valido = (F.col("cantidad_observaciones") >= min_observaciones) & (F.col("desviacion_estandar") > 0)
    return (df.withColumn("z_score", F.when(valido, F.col("_centrado") / F.col("desviacion_estandar")))
            .withColumn("es_anomalia", F.when(F.col("z_score").isNotNull(), F.abs("z_score") >= float(umbral_z)))
            .withColumn("estado", F.when(F.col("cantidad_observaciones") < min_observaciones, "muestra_insuficiente")
                        .when(F.col("desviacion_estandar") == 0, "grupo_constante").otherwise("evaluada"))
            .withColumn("umbral_z", F.lit(float(umbral_z)))
            .withColumn("min_observaciones", F.lit(min_observaciones)).drop("_centrado")
            .orderBy("fecha_utc", "sensor_id", "lectura_id", "zona_id", "tipo_sensor", "variable",
                     "unidad", "fuente", "sintetico", "valor"))
