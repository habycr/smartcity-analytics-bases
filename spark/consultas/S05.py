"""S05: actividad por zona, medida en cantidad de lecturas."""

from pyspark.sql import DataFrame, Window, functions as F

from spark.consultas.S07 import _seleccionar


def _filtrar(lecturas, *, fuente, desde, hasta, zona_id, variable, tipo_sensor, sintetico):
    if fuente is not None and (not isinstance(fuente, str) or not fuente.strip()):
        raise ValueError("fuente debe ser una cadena no vacía")
    datos = _seleccionar(
        lecturas, desde=desde, hasta=hasta, zona_id=zona_id, variable=variable,
        tipo_sensor=tipo_sensor, sintetico=sintetico,
    )
    return datos if fuente is None else datos.where(F.col("fuente") == fuente)


def ranking_zonas(
    lecturas: DataFrame, *, desde=None, hasta=None, zona_id=None, variable=None,
    tipo_sensor=None, sintetico=None, fuente=None,
) -> DataFrame:
    """Cuenta filas por zona; asigna posiciones independientes por fuente/naturaleza.

    Los duplicados cuentan como lecturas. Ante un empate se usa zona_id ASC.
    Las fechas siguen el intervalo [desde, hasta) en UTC.
    """
    datos = _filtrar(
        lecturas, fuente=fuente, desde=desde, hasta=hasta, zona_id=zona_id,
        variable=variable, tipo_sensor=tipo_sensor, sintetico=sintetico,
    )
    posiciones = Window.partitionBy("fuente", "sintetico").orderBy(
        F.desc("cantidad_lecturas"), F.asc("zona_id"),
    )
    return (
        datos.groupBy("zona_id", "fuente", "sintetico")
        .agg(F.count(F.lit(1)).alias("cantidad_lecturas"))
        .withColumn("posicion", F.row_number().over(posiciones))
        .orderBy("fuente", "sintetico", "posicion")
    )


def perfil_horario_movilidad(
    lecturas: DataFrame, *, variable, desde=None, hasta=None, zona_id=None,
    tipo_sensor=None, sintetico=None, fuente=None,
) -> DataFrame:
    """Cuenta lecturas por hora UTC para una variable de movilidad declarada.

    El llamador identifica la variable compatible usando el catálogo de entrada.
    El conteo describe observaciones, sin inferir vehículos ni flujos.
    """
    if not isinstance(variable, str) or not variable.strip():
        raise ValueError("el perfil de movilidad requiere una variable explícita")
    datos = _filtrar(
        lecturas, fuente=fuente, desde=desde, hasta=hasta, zona_id=zona_id,
        variable=variable, tipo_sensor=tipo_sensor, sintetico=sintetico,
    )
    claves = ("periodo_inicio", "zona_id", "tipo_sensor", "variable", "unidad", "fuente", "sintetico")
    return (
        datos.withColumn("periodo_inicio", F.date_trunc("hour", "fecha_utc"))
        .groupBy(*claves)
        .agg(F.count(F.lit(1)).alias("cantidad_lecturas"))
        .orderBy(*claves)
    )
