"""S10: consolidación de salidas Spark verificadas de una misma instantánea."""

import json
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from spark.consultas.S01 import instante_utc
from spark.publicacion import leer_publicacion, validar_run_id


_CONSULTAS = tuple(f"S{indice:02}" for indice in range(1, 10))
_PENDIENTES = {"S02", "S08"}  # Estado histórico cuando aún falta su publicación; no implica ausencia del algoritmo.
_DIMENSIONES = {"zonas_distintas": "zona_id", "fuentes_distintas": "fuente",
                "naturalezas_distintas": "sintetico"}
_COBERTURA = {
    "S04": ("correlacion_pearson", "presente", "Correlación Pearson definida"),
    "S06": ("ventana_completa", "verdadero", "Ventana móvil completa"),
    "S07": ("es_anomalia", "presente", "Lecturas evaluadas (incluye no anomalías)"),
    "S09": ("comparable", "verdadero", "Grupos que cumplen el mínimo de celdas comunes"),
}
_ESQUEMA = T.StructType([
    T.StructField("consulta", T.StringType(), False),
    T.StructField("estado", T.StringType(), False),
    T.StructField("snapshot_id", T.StringType(), False),
    T.StructField("run_id_origen", T.StringType()),
    T.StructField("fecha_ejecucion_utc", T.TimestampType()),
    T.StructField("version_motor_origen", T.StringType()),
    T.StructField("cantidad_resultados", T.LongType()),
    T.StructField("primer_instante_resultado_utc", T.TimestampType()),
    T.StructField("ultimo_instante_resultado_utc", T.TimestampType()),
    T.StructField("zonas_distintas", T.LongType()),
    T.StructField("fuentes_distintas", T.LongType()),
    T.StructField("naturalezas_distintas", T.LongType()),
    T.StructField("filas_con_cobertura", T.LongType()),
    T.StructField("criterio_cobertura", T.StringType()),
    T.StructField("filtros_json", T.StringType()),
    T.StructField("parametros_json", T.StringType()),
])


def _serializar_metadatos(datos):
    return json.dumps(datos, sort_keys=True, ensure_ascii=False, allow_nan=False)


def _intervalo(columnas):
    if "periodo_inicio" in columnas:
        return F.col("periodo_inicio"), F.col("periodo_inicio")
    if "fecha_utc" in columnas:
        return F.col("fecha_utc"), F.col("fecha_utc")
    if {"primer_instante_base", "primer_instante_comparacion",
        "ultimo_instante_base", "ultimo_instante_comparacion"} <= columnas:
        return (
            F.least("primer_instante_base", "primer_instante_comparacion"),
            F.greatest("ultimo_instante_base", "ultimo_instante_comparacion"),
        )
    return F.lit(None).cast("timestamp"), F.lit(None).cast("timestamp")


def _resumir(salida, manifiesto):
    consulta = manifiesto["consulta"]
    columnas = set(salida.columns)
    inicio, fin = _intervalo(columnas)
    agregados = {
        "cantidad_resultados": F.count("*"),
        "primer_instante_resultado_utc": F.min(inicio),
        "ultimo_instante_resultado_utc": F.max(fin),
    }
    for destino, origen in _DIMENSIONES.items():
        if origen in columnas:
            agregados[destino] = F.count_distinct(origen)

    cobertura = _COBERTURA.get(consulta)
    criterio = None
    if cobertura is not None:
        columna, prueba, criterio = cobertura
        if columna not in columnas:
            raise ValueError(f"La publicación {consulta} omite su campo de cobertura")
        evaluada = F.col(columna).isNotNull() if prueba == "presente" else F.col(columna)
        agregados["filas_con_cobertura"] = F.count(F.when(evaluada, 1))

    literales = {
        "consulta": consulta,
        "estado": "COMPLETADO" if manifiesto["cantidad_resultados"] else "VACIO",
        "snapshot_id": manifiesto["snapshot_id"],
        "run_id_origen": manifiesto["run_id"],
        "fecha_ejecucion_utc": instante_utc(manifiesto["fecha_ejecucion_utc"]),
        "version_motor_origen": manifiesto.get("version_motor"),
        "criterio_cobertura": criterio,
        "filtros_json": _serializar_metadatos(manifiesto["filtros"]),
        "parametros_json": _serializar_metadatos(manifiesto["parametros"]),
    }
    resumen = salida.agg(*(expr.alias(nombre) for nombre, expr in agregados.items()))
    return resumen.select(*(
        (F.col(campo.name) if campo.name in agregados else F.lit(literales.get(campo.name)))
        .cast(campo.dataType).alias(campo.name)
        for campo in _ESQUEMA
    ))


def consolidar_publicaciones(
    sesion: SparkSession, publicaciones: str | Path, run_ids: list[str] | tuple[str, ...],
    *, snapshot_id: str | None = None,
) -> DataFrame:
    """Valida Parquet/manifiesto y resume distribuidamente hasta un run por consulta.

    Se conserva el ámbito real de cada resultado, sin mezclar consultas de
    snapshots diferentes. El ámbito temporal es la cobertura observable en la
    salida, que puede ser más estrecha que el período solicitado.
    """
    if not isinstance(run_ids, (list, tuple)) or not 1 <= len(run_ids) <= len(_CONSULTAS):
        raise ValueError("Indique entre una y nueve publicaciones de origen")
    for run_id in run_ids:
        validar_run_id(run_id)
    if len(set(run_ids)) != len(run_ids):
        raise ValueError("Los run_id de origen deben ser distintos")

    resumenes = {}
    for run_id in run_ids:
        salida, manifiesto = leer_publicacion(sesion, Path(publicaciones) / run_id, "parquet")
        consulta = manifiesto["consulta"]
        if consulta not in _CONSULTAS or consulta in resumenes:
            raise ValueError("Se admite una publicación por consulta Spark S01–S09")
        if snapshot_id is None:
            snapshot_id = manifiesto["snapshot_id"]
        if manifiesto["snapshot_id"] != snapshot_id:
            raise ValueError("Las publicaciones deben corresponder a la misma instantánea")
        resumenes[consulta] = _resumir(salida, manifiesto)

    sin_publicacion = [
        (consulta, "PENDIENTE" if consulta in _PENDIENTES else "SIN_PUBLICACION",
         snapshot_id, *([None] * (len(_ESQUEMA) - 3)))
        for consulta in _CONSULTAS if consulta not in resumenes
    ]
    marcos = list(resumenes.values())
    for fila in sin_publicacion:
        marcos.append(sesion.range(1).select(*(
            F.lit(valor).cast(campo.dataType).alias(campo.name)
            for campo, valor in zip(_ESQUEMA, fila)
        )))
    reporte = marcos[0]
    for resumen in marcos[1:]:
        reporte = reporte.unionByName(resumen)
    return reporte.orderBy("consulta")
