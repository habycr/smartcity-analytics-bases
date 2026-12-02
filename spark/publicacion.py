"""Publicación local por ejecución; propuesta de intercambio para Fabio."""
import json
import re
from datetime import datetime, timezone
from functools import reduce
from operator import or_
from pathlib import Path

from pyspark.sql import DataFrame, functions as F, types as T

from spark.contrato import exigir_utc

VERSION = "smartcity.spark.salidas.v1"
CONSULTAS = ("S01", "S02", "S03", "S04", "S05", "S06", "S07", "S08", "S09", "S10")
FILTROS = {"desde", "hasta", "zona_id", "sintetico", "variable", "tipo_sensor"}
PARAMETROS_CONSULTA = {"S01": set(), "S02": set(), "S08": set(), "S03": {"granularidad"},
    "S04": {"granularidad", "variable_x", "variable_y", "unidad_x", "unidad_y", "tipo_sensor_x", "tipo_sensor_y", "min_pares"},
    "S05": {"perfil_movilidad"},
    "S06": {"granularidad", "ventana_periodos"}, "S07": {"umbral_z", "min_observaciones"},
    "S09": {"anio_base", "anio_comparacion", "perfil", "min_celdas"}, "S10": set()}


def validar_run_id(run_id):
    if not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,79}", run_id):
        raise ValueError("run_id debe tener 1-80 letras/dígitos/guiones/guiones bajos")


def _ruta_salida(salida):
    if not isinstance(salida, (str, Path)):
        raise ValueError("La salida debe ser una ruta local")
    texto = str(salida)
    ruta = Path(texto).expanduser()
    if (not texto.strip() or "://" in texto or ".." in ruta.parts or
            ".git" in ruta.parts or ruta.resolve() == Path("/") or ruta.resolve() == Path.cwd().resolve()):
        raise ValueError("Use un directorio local de resultados, sin .. ni .git")
    for padre in (ruta, *ruta.parents):
        if padre.is_symlink():
            raise ValueError("No se admiten enlaces simbólicos en la ruta de salida")
    if ruta.exists() and not ruta.is_dir():
        raise ValueError("La salida debe ser un directorio")
    return ruta.resolve()


def _guardar_manifiesto(raiz, manifiesto):
    temporal = raiz / "manifiesto.tmp"
    with temporal.open("x", encoding="utf-8") as f:
        json.dump(manifiesto, f, ensure_ascii=False, indent=2, allow_nan=False)
        f.write("\n")
    temporal.replace(raiz / "manifiesto.json")  # Solo dentro del run reservado.


def _esquema_json(esquema):
    return T.StructType([T.StructField(c.name, T.StringType() if isinstance(
        c.dataType, (T.DecimalType, T.TimestampType)) else c.dataType, True) for c in esquema])


def _para_json(df):
    columnas = []
    for c in df.schema:
        valor = F.col(c.name)
        if isinstance(c.dataType, T.DecimalType):
            valor = valor.cast("string")
        elif isinstance(c.dataType, T.TimestampType):
            valor = F.date_format(valor, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")
        columnas.append(valor.alias(c.name))
    return df.select(*columnas)


def _metadatos_seguros(consulta, parametros, filtros):
    if consulta not in CONSULTAS:
        raise ValueError("Consulta de publicación desconocida")
    if not isinstance(parametros, dict) or set(parametros) - PARAMETROS_CONSULTA[consulta]:
        raise ValueError("Parámetros de publicación desconocidos")
    permitidos = FILTROS - ({"desde", "hasta"} if consulta == "S09" else set())
    if consulta in ("S01", "S04"):
        permitidos -= {"variable", "tipo_sensor"}
    elif consulta in ("S05", "S02", "S08"):
        permitidos.add("fuente")
        if consulta in ("S02", "S08"):
            permitidos -= {"variable", "tipo_sensor"}
    elif consulta == "S10":
        permitidos = set()
    if not isinstance(filtros, dict) or set(filtros) - permitidos:
        raise ValueError("Filtros de publicación desconocidos")
    # Solo valores escalares analíticos; nunca configuración de conexión/entorno.
    for valor in (*parametros.values(), *filtros.values()):
        if valor is not None and type(valor) not in (str, bool, int, float):
            raise ValueError("Los metadatos deben ser escalares JSON normalizados")
    json.dumps([parametros, filtros], allow_nan=False)


def publicar(resultado: DataFrame, *, consulta, salida, run_id, snapshot_id,
             parametros=None, filtros=None):
    """Escribe Parquet y JSONL distribuidos. Nunca sobrescribe un run existente.

    Primero se materializa Parquet y después se genera JSONL desde él, evitando
    recalcular la consulta dos veces. COMPLETADO solo se publica al terminar.
    Una falla conserva el directorio y un manifiesto FALLIDO para diagnóstico.
    """
    exigir_utc(resultado)
    validar_run_id(run_id)
    if (not isinstance(snapshot_id, str) or not snapshot_id.strip() or len(snapshot_id) > 160 or
            "://" in snapshot_id or any(c in snapshot_id for c in "\r\n")):
        raise ValueError("snapshot_id debe ser una referencia de datos sin secretos")
    parametros = {} if parametros is None else parametros
    filtros = {} if filtros is None else filtros
    _metadatos_seguros(consulta, parametros, filtros)
    tipos = (T.StringType, T.BooleanType, T.IntegerType, T.LongType, T.DoubleType, T.DecimalType, T.TimestampType)
    if len(set(resultado.columns)) != len(resultado.columns) or any(not isinstance(c.dataType, tipos) for c in resultado.schema):
        raise ValueError("Esquema de publicación no soportado")
    raiz = _ruta_salida(salida) / run_id
    raiz.parent.mkdir(parents=True, exist_ok=True)
    raiz.mkdir(exist_ok=False)  # Reserva exclusiva; igual run_id siempre falla.
    m = {"version_contrato": VERSION, "run_id": run_id, "consulta": consulta,
        "motor": "Apache Spark", "version_motor": resultado.sparkSession.version,
        "fecha_ejecucion_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "snapshot_id": snapshot_id, "parametros": parametros, "filtros": filtros,
        "snapshot_verificacion": "Referencia proporcionada por el ejecutor; coordinar manifiesto de entrada con Edward",
        "esquema_salida": resultado.schema.jsonValue(), "cantidad_resultados": None,
        "ruta_resultados": {"parquet": "parquet", "jsonl": "jsonl"},
        "formato": ["parquet", "jsonl"], "estado": "EN_PROCESO",
        "metodo_analitico": {"S01": "conteo de filas por sensor", "S03": "agregación temporal UTC",
            "S02": "eventos únicos por zona y coordenadas", "S08": "eventos únicos por categoría y severidad",
            "S04": "Pearson de medias emparejadas", "S05": "conteo de lecturas por zona",
            "S06": "variación y media móvil de períodos consecutivos",
            "S07": "Z-score interno con desviación muestral", "S09": "medias de celdas horarias homólogas",
            "S10": "consolidación de resultados y cobertura de ejecuciones Spark"}[consulta],
        "orden_archivos": "No garantizado; ordenar por claves de la consulta al consumir",
        "representacion_jsonl": {"decimal": "texto exacto con escala del esquema",
            "timestamp": "UTC YYYY-MM-DDTHH:mm:ss.ffffffZ", "null": "null explícito"}}
    if consulta == "S05" and parametros.get("perfil_movilidad"):
        m["metodo_analitico"] = "conteo horario UTC de lecturas de una variable de movilidad"
    _guardar_manifiesto(raiz, m)
    try:
        resultado.write.mode("errorifexists").parquet((raiz / "parquet").as_uri())
        materializado = resultado.sparkSession.read.parquet((raiz / "parquet").as_uri())
        m["cantidad_resultados"] = materializado.count()
        _para_json(materializado).write.mode("errorifexists").option("ignoreNullFields", "false").json((raiz / "jsonl").as_uri())
        m["estado"] = "COMPLETADO"
        _guardar_manifiesto(raiz, m)
    except Exception as exc:
        m["estado"], m["error_tipo"] = "FALLIDO", type(exc).__name__
        _guardar_manifiesto(raiz, m)
        raise
    return m


def validar_manifiesto(m):
    if not isinstance(m, dict) or m.get("version_contrato") != VERSION or m.get("estado") != "COMPLETADO":
        raise ValueError("Manifiesto no completado o versión incompatible")
    validar_run_id(m.get("run_id"))
    if not {"fecha_ejecucion_utc", "snapshot_id", "esquema_salida", "parametros", "filtros"} <= m.keys():
        raise ValueError("Faltan campos obligatorios en el manifiesto")
    try:
        fecha = datetime.fromisoformat(m["fecha_ejecucion_utc"].replace("Z", "+00:00"))
        if fecha.tzinfo is None or fecha.utcoffset().total_seconds() != 0:
            raise ValueError("fecha_ejecucion_utc debe ser UTC")
    except (TypeError, AttributeError) as exc:
        raise ValueError("Fecha de manifiesto inválida") from exc
    if not isinstance(m["snapshot_id"], str) or not m["snapshot_id"].strip() or "://" in m["snapshot_id"]:
        raise ValueError("Referencia de snapshot inválida")
    if m.get("motor") != "Apache Spark" or m.get("consulta") not in CONSULTAS:
        raise ValueError("Origen analítico inválido")
    if m.get("ruta_resultados") != {"parquet": "parquet", "jsonl": "jsonl"}:
        raise ValueError("Rutas del manifiesto inválidas")
    if m.get("formato") != ["parquet", "jsonl"]:
        raise ValueError("Formatos del manifiesto inválidos")
    if type(m.get("cantidad_resultados")) is not int or m["cantidad_resultados"] < 0:
        raise ValueError("Conteo del manifiesto inválido")
    _metadatos_seguros(m["consulta"], m.get("parametros"), m.get("filtros"))
    T.StructType.fromJson(m["esquema_salida"])
    return m


def leer_publicacion(sesion, ruta_run, formato="parquet"):
    """Lectura tipada y validación del conteo; no depende de inferencia JSON."""
    if formato not in ("parquet", "jsonl"):
        raise ValueError("Formato permitido: parquet o jsonl")
    if sesion.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Se requiere spark.sql.session.timeZone=UTC")
    ruta = _ruta_salida(ruta_run)
    manifiesto = ruta / "manifiesto.json"
    datos = ruta / formato
    if manifiesto.is_symlink() or datos.is_symlink() or any(p.is_symlink() for p in datos.iterdir()):
        raise ValueError("La publicación no admite enlaces simbólicos")
    m = validar_manifiesto(json.loads(manifiesto.read_text(encoding="utf-8")))
    if ruta.name != m["run_id"]:
        raise ValueError("El directorio no coincide con run_id")
    esquema = T.StructType.fromJson(m["esquema_salida"])
    if formato == "parquet":
        df = sesion.read.parquet(datos.as_uri())
        if [(c.name, c.dataType) for c in df.schema] != [(c.name, c.dataType) for c in esquema]:
            raise ValueError("Esquema Parquet distinto del manifiesto")
    else:
        df = sesion.read.schema(_esquema_json(esquema)).option("mode", "FAILFAST").json(datos.as_uri())
        invalidos, columnas = [], []
        for c in esquema:
            col = F.col(c.name)
            if isinstance(c.dataType, T.DecimalType):
                p, s = c.dataType.precision, c.dataType.scale
                fraccion = rf"(\.[0-9]{{1,{s}}})?" if s else ""
                entero = "0" if p == s else rf"(0|[1-9][0-9]{{0,{p-s-1}}})"
                patron = rf"^-?{entero}{fraccion}$"
                invalidos.append(col.isNotNull() & ~col.rlike(patron))
                col = col.cast(c.dataType)
            elif isinstance(c.dataType, T.TimestampType):
                patron = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z$"
                convertido = F.try_to_timestamp(c.name, F.lit("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"))
                invalidos.append(col.isNotNull() & (~col.rlike(patron) | convertido.isNull()))
                col = convertido
            columnas.append(col.alias(c.name))
        if invalidos and df.where(reduce(or_, invalidos)).limit(1).count():
            raise ValueError("JSONL decimal/timestamp incompatible; no se permite redondeo ni fechas sin UTC")
        df = df.select(*columnas)
    exigir_utc(df)
    if df.count() != m["cantidad_resultados"]:
        raise ValueError("Conteo de salida distinto del manifiesto")
    return df, m
