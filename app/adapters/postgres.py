"""Consultas PostgreSQL de solo lectura con parámetros y paginación estable."""

from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone

from app.contracts import NoCoverage, Unavailable


_DESDE = datetime(2025, 1, 1, tzinfo=timezone.utc)
_HASTA = datetime(2026, 1, 1, tzinfo=timezone.utc)
_CATALOGO = frozenset({"zona", "tipo"})
_ZONA = frozenset({"zona"})
_SIN_FILTROS = frozenset()
SUPPORTED_FILTERS = {
    **dict.fromkeys(("Q01", "Q02", "Q03", "Q04", "Q05", "Q06", "Q07", "C02", "C04"), _CATALOGO),
    **dict.fromkeys(("Q08", "Q09", "C01"), _ZONA),
    "Q10": _CATALOGO | {"desde", "hasta"},
    "C03": _SIN_FILTROS,
    "C05": frozenset({"variable"}),
}

_SENSORES = """
    SELECT id_sensor, nombre, tipo_sensor, fecha_instalacion, estado,
           id_ubicacion, id_organismo
    FROM public.sensor
    WHERE (%(zona)s::text IS NULL OR id_ubicacion = %(zona)s)
      AND (%(tipo)s::text IS NULL OR tipo_sensor = %(tipo)s)
"""
_ZONA_VISTA = "(%(zona)s::text IS NULL OR id_ubicacion = %(zona)s)"

# Las sentencias fijas conservan las agrupaciones, población y top de los SQL
# versionados. La parametrización permite aplicar los filtros antes de agregar.
_QUERIES = {
    "Q01": f"""
        WITH sensores AS ({_SENSORES})
        SELECT tipo_sensor, COUNT(*) AS cantidad_sensores
        FROM sensores GROUP BY tipo_sensor ORDER BY tipo_sensor
    """,
    "Q02": f"""
        WITH sensores AS ({_SENSORES})
        SELECT u.id_ubicacion, u.nombre_zona, COUNT(s.id_sensor) AS cantidad_sensores
        FROM public.ubicacion AS u LEFT JOIN sensores AS s USING (id_ubicacion)
        WHERE (%(zona)s::text IS NULL OR u.id_ubicacion = %(zona)s)
        GROUP BY u.id_ubicacion, u.nombre_zona ORDER BY u.id_ubicacion
    """,
    "Q03": f"""
        WITH sensores AS ({_SENSORES})
        SELECT estados.estado, COUNT(s.id_sensor) AS cantidad_sensores
        FROM (VALUES ('activo'), ('inactivo')) AS estados(estado)
        LEFT JOIN sensores AS s USING (estado)
        GROUP BY estados.estado ORDER BY estados.estado
    """,
    "Q04": f"""
        WITH sensores AS ({_SENSORES})
        SELECT o.id_organismo, o.nombre AS organismo, COUNT(DISTINCT s.id_sensor) AS cantidad_sensores
        FROM public.organismo_responsable AS o LEFT JOIN sensores AS s USING (id_organismo)
        GROUP BY o.id_organismo, o.nombre ORDER BY cantidad_sensores DESC, o.nombre, o.id_organismo
    """,
    "Q05": f"""
        WITH sensores AS ({_SENSORES})
        SELECT u.id_ubicacion, u.nombre_zona, u.distrito, COUNT(s.id_sensor) AS cantidad_sensores
        FROM public.ubicacion AS u LEFT JOIN sensores AS s USING (id_ubicacion)
        GROUP BY u.id_ubicacion, u.nombre_zona, u.distrito
        HAVING COUNT(s.id_sensor) > 0
        ORDER BY cantidad_sensores DESC, u.id_ubicacion
    """,
    "Q06": f"""
        WITH sensores AS ({_SENSORES})
        SELECT EXTRACT(YEAR FROM fecha_instalacion)::int AS anio_instalacion,
               COUNT(*) AS cantidad_sensores
        FROM sensores WHERE fecha_instalacion IS NOT NULL
        GROUP BY anio_instalacion ORDER BY anio_instalacion
    """,
    "Q07": f"""
        WITH sensores AS ({_SENSORES})
        SELECT s.id_sensor, s.nombre, s.tipo_sensor, s.estado
        FROM sensores AS s
        WHERE NOT EXISTS (SELECT 1 FROM public.medicion AS m WHERE m.id_sensor = s.id_sensor)
        ORDER BY s.id_sensor
    """,
    "Q08": f"""
        SELECT id_ubicacion, nombre_zona, cantidad_sensores
        FROM public.vw_resumen_sensores_ubicacion
        WHERE cantidad_sensores > 0 AND {_ZONA_VISTA}
        ORDER BY cantidad_sensores DESC, id_ubicacion
    """,
    "Q09": f"""
        SELECT id_ubicacion, nombre_zona, distrito, cantidad_sensores, sensores_activos, sensores_inactivos
        FROM public.vw_resumen_sensores_ubicacion
        WHERE sensores_inactivos > 0 AND {_ZONA_VISTA} ORDER BY id_ubicacion
    """,
    "Q10": """
        SELECT f.id_sensor, f.nombre_sensor, f.id_ubicacion, f.cantidad_mediciones,
               f.primera_medicion, f.ultima_medicion
        FROM public.fn_actividad_sensores(%(zona)s, %(desde)s, %(hasta)s) AS f
        JOIN public.sensor AS s USING (id_sensor)
        WHERE (%(tipo)s::text IS NULL OR s.tipo_sensor = %(tipo)s)
        ORDER BY f.cantidad_mediciones DESC, f.id_sensor
    """,
    "C01": f"""
        SELECT SUM(sensores_activos) AS total_activos, SUM(sensores_inactivos) AS total_inactivos
        FROM public.vw_resumen_sensores_ubicacion WHERE {_ZONA_VISTA}
    """,
    "C02": f"""
        WITH sensores AS ({_SENSORES}), activos AS (
            SELECT tipo_sensor FROM sensores WHERE estado = 'activo'
        )
        SELECT tipo_sensor, COUNT(*) AS cantidad FROM activos
        GROUP BY tipo_sensor ORDER BY tipo_sensor
    """,
    "C03": """
        SELECT nombre_zona, cantidad_sensores
        FROM public.vw_resumen_sensores_ubicacion
        WHERE cantidad_sensores > (SELECT AVG(cantidad_sensores) FROM public.vw_resumen_sensores_ubicacion)
        ORDER BY cantidad_sensores DESC, nombre_zona, id_ubicacion
    """,
    "C04": f"""
        WITH sensores AS ({_SENSORES})
        SELECT ROW_NUMBER() OVER (ORDER BY nombre, id_sensor) AS numero, id_sensor, nombre
        FROM sensores ORDER BY numero
    """,
    "C05": """
        SELECT fecha, id_variable, nombre_variable, unidad_canonica, cantidad_mediciones,
               promedio, valor_minimo, valor_maximo
        FROM public.mv_resumen_mediciones_diarias
        WHERE (%(variable)s::text IS NULL OR nombre_variable = %(variable)s)
        ORDER BY fecha DESC, id_variable
    """,
}


class PostgresError(RuntimeError):
    """Mensaje apto para la interfaz, independiente del error del controlador."""


@contextmanager
def _reader(config):
    if not config.pg_dsn:
        raise Unavailable("PostgreSQL carece de conexión configurada.")
    try:
        import psycopg2
    except ImportError:
        raise Unavailable("Falta instalar el controlador psycopg2.") from None

    seconds = int(config.timeout)
    try:
        with closing(psycopg2.connect(
            config.pg_dsn,
            connect_timeout=max(2, seconds),
            options=(
                f"-c statement_timeout={seconds * 1000} -c lock_timeout={seconds * 1000} "
                f"-c idle_in_transaction_session_timeout={seconds * 1000} "
                "-c timezone=UTC -c search_path=pg_catalog,public"
            ),
        )) as conn:
            conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
            with conn.cursor() as cursor:
                yield cursor
    except psycopg2.Error as error:
        if error.pgcode in {"42P01", "42883", "55000"}:
            raise PostgresError("Falta un objeto requerido o la vista materializada no está poblada.") from None
        if error.pgcode == "42501":
            raise PostgresError("El rol de lectura no tiene los permisos requeridos.") from None
        if error.pgcode == "57014":
            raise PostgresError("La consulta PostgreSQL superó el tiempo de espera.") from None
        raise PostgresError("PostgreSQL no pudo completar la operación.") from None


def health(config):
    """Valida el acceso y el esquema de todas las consultas Q01–Q10."""
    with _reader(config) as cursor:
        for query_id in (f"Q{number:02}" for number in range(1, 11)):
            cursor.execute(
                _QUERIES[query_id] + " LIMIT 0",
                dict(zona=None, tipo=None, desde=_DESDE, hasta=_HASTA),
            )
    return "Conexión, permisos y esquema de las consultas Q01–Q10 comprobados."


def execute(spec, filters, params, config):
    query_id = spec.id
    query = _QUERIES[query_id]
    effective = {
        name: value for name in SUPPORTED_FILTERS[query_id]
        if (value := getattr(filters, name, None)) is not None
    }
    bindings = dict(zona=None, tipo=None, variable=None)
    bindings.update(effective)
    if query_id == "Q10":
        desde, hasta = effective.get("desde"), effective.get("hasta")
        if desde is None and hasta is None:
            desde, hasta = _DESDE, _HASTA
        if desde is None or hasta is None or desde >= hasta:
            raise ValueError("Q10 requiere un intervalo UTC con inicio anterior al fin.")
        effective.update(desde=desde, hasta=hasta)
        bindings.update(desde=desde, hasta=hasta)
    limit = int(params.get("limit", 100))
    offset = int(params.get("offset", 0))
    if not 1 <= limit <= 1000 or not 0 <= offset <= 1_000_000:
        raise ValueError("Paginación PostgreSQL fuera de límites.")
    if query_id in {"Q05", "Q10", "C05"}:
        limit = min(limit, max(0, 20 - offset))
    bindings.update(limit=limit, offset=offset)
    with _reader(config) as cursor:
        cursor.execute(query + " LIMIT %(limit)s OFFSET %(offset)s", bindings)
        columns = [column.name for column in cursor.description]
        rows = [dict(zip(columns, row, strict=True)) for row in cursor]
        metadata = {"columns": columns, "applied_filters": effective}
        if query_id == "Q06":
            cursor.execute(
                f"WITH sensores AS ({_SENSORES}) SELECT COUNT(*) FROM sensores WHERE fecha_instalacion IS NULL",
                bindings,
            )
            metadata["sin_fecha_instalacion"] = cursor.fetchone()[0]
        if query_id == "C05":
            metadata["advertencia"] = "Vista materializada de actualización manual; frescura sin verificar."
    return rows, metadata


_OBSERVATIONS = """
    FROM public.vw_exportacion_hdfs
    WHERE (%(desde)s::timestamptz IS NULL OR fecha_utc >= %(desde)s)
      AND (%(hasta)s::timestamptz IS NULL OR fecha_utc < %(hasta)s)
      AND (%(zona)s::text IS NULL OR zona_id = %(zona)s)
      AND (%(tipo)s::text IS NULL OR tipo_sensor = %(tipo)s)
      AND (%(variable)s::text IS NULL OR variable = %(variable)s)
      AND (%(fuente)s::text IS NULL OR fuente = %(fuente)s)
      AND (%(sensor)s::text IS NULL OR sensor_id = %(sensor)s)
      AND (%(naturaleza)s::text IS NULL
           OR (%(naturaleza)s = 'real' AND sintetico IS FALSE)
           OR (%(naturaleza)s = 'sintetica' AND sintetico IS TRUE)
           OR (%(naturaleza)s = 'desconocida' AND sintetico IS NULL))
"""
_NATURE = """
    CASE WHEN sintetico IS FALSE THEN 'real' WHEN sintetico IS TRUE THEN 'sintetico'
         ELSE 'desconocido' END AS naturaleza
"""


def _rows(cursor, query, bindings):
    cursor.execute(query, bindings)
    columns = [column.name for column in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor]


def _overview_bindings(filters):
    args = {
        name: getattr(filters, name, None)
        for name in ("desde", "hasta", "zona", "tipo", "variable", "fuente", "sensor", "naturaleza")
    }
    args["naturaleza"] = {
        "reales": "real", "sintetico": "sintetica", "sinteticos": "sintetica",
        "sintética": "sintetica", "sintéticas": "sintetica", "desconocido": "desconocida",
        "todos": None, "todas": None,
    }.get(args["naturaleza"], args["naturaleza"])
    if args["naturaleza"] not in (None, "real", "sintetica", "desconocida"):
        raise ValueError("Naturaleza PostgreSQL desconocida.")
    return args


def overview(filters, config):
    """Devuelve agregados exactos y acotados de PostgreSQL para la portada."""
    args = _overview_bindings(filters)
    with _reader(config) as cursor:
        catalog = _rows(cursor, """
            SELECT COUNT(*) AS sensores,
                   COUNT(*) FILTER (WHERE estado = 'activo') AS activos,
                   COUNT(*) FILTER (WHERE estado = 'inactivo') AS inactivos
            FROM public.vw_catalogo_sensores
            WHERE (%(zona)s::text IS NULL OR id_ubicacion = %(zona)s)
              AND (%(tipo)s::text IS NULL OR tipo_sensor = %(tipo)s)
              AND (%(sensor)s::text IS NULL OR id_sensor = %(sensor)s)
        """, args)[0]
        series = _rows(cursor, f"""
            SELECT date_trunc('day', fecha_utc) AS periodo, zona_id AS zona, variable, unidad,
                   fuente, {_NATURE}, COUNT(*) AS cantidad, SUM(valor) AS suma, MAX(valor) AS maximo
            {_OBSERVATIONS}
            GROUP BY periodo, zona_id, variable, unidad, fuente, sintetico
            ORDER BY periodo DESC, zona, variable, unidad, fuente, naturaleza LIMIT 3501
        """, args)
        totals = _rows(cursor, f"""
            SELECT variable, unidad, fuente, {_NATURE},
                   COUNT(*) AS cantidad, SUM(valor) AS suma, MAX(valor) AS maximo,
                   MIN(fecha_utc) AS desde_observado, MAX(fecha_utc) AS hasta_observado
            {_OBSERVATIONS}
            GROUP BY variable, unidad, fuente, sintetico
            ORDER BY variable, unidad, fuente, naturaleza LIMIT 501
        """, args)
        observations = _rows(cursor, f"""
            SELECT COUNT(*) AS mediciones, COUNT(DISTINCT sensor_id) AS sensores_con_lecturas,
                   COUNT(DISTINCT COALESCE(sintetico::text, 'desconocido')) AS naturalezas,
                   MIN(fecha_utc) AS desde_observado, MAX(fecha_utc) AS hasta_observado
            {_OBSERVATIONS}
        """, args)[0]
        distribution = _rows(cursor, f"""
            SELECT tipo_sensor AS tipo, fuente, {_NATURE}, COUNT(*) AS cantidad
            {_OBSERVATIONS}
            GROUP BY tipo_sensor, fuente, sintetico
            ORDER BY cantidad DESC, tipo, fuente, naturaleza LIMIT 25
        """, args)
        points = _rows(cursor, f"""
            SELECT zona_id AS zona, latitud, longitud, fuente, {_NATURE}, COUNT(*) AS cantidad
            {_OBSERVATIONS}
              AND latitud BETWEEN -90 AND 90 AND longitud BETWEEN -180 AND 180
            GROUP BY zona_id,latitud,longitud,fuente,sintetico
            ORDER BY cantidad DESC, zona, fuente, naturaleza, latitud, longitud LIMIT 1001
        """, args)
    return {
        "catalog": catalog, "series": series[:3500], "totals": totals[:500],
        "observations": observations, "map": points[:1000],
        "distribution": distribution[:24], "distribution_truncated": len(distribution) > 24,
        "truncated": len(series) > 3500, "totals_truncated": len(totals) > 500,
        "map_truncated": len(points) > 1000,
    }


def observation_volume(filters, config, grain):
    """Serie de conteos UTC para el detalle IoT, conservando su procedencia."""
    if grain not in {"minute", "hour", "day"}:
        raise ValueError("Granularidad IoT inválida.")
    maximum_days = {"minute": 7, "hour": 31}.get(grain)
    if maximum_days and (filters.desde is None or filters.hasta is None or
                         filters.hasta - filters.desde > timedelta(days=maximum_days)):
        raise NoCoverage(f"Selecciona un período de hasta {maximum_days} días para esta granularidad.")
    args = _overview_bindings(filters) | {"grain": grain}
    with _reader(config) as cursor:
        rows = _rows(cursor, f"""
            SELECT date_trunc(%(grain)s, fecha_utc) AS periodo, fuente, {_NATURE}, COUNT(*) AS cantidad
            {_OBSERVATIONS}
            GROUP BY periodo, fuente, sintetico
            ORDER BY periodo DESC, fuente, naturaleza LIMIT 1001
        """, args)
    return rows[:1000], len(rows) > 1000
