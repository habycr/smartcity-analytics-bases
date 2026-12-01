"""Integración de solo lectura con consultas entregadas por el equipo Hadoop."""

import logging
import re
from contextlib import closing
from pathlib import Path

from app.contracts import NoCoverage, Unavailable


_IDS = ("H01", "H02", "H03", "H04", "H05")
_FILTERS = frozenset({"desde", "hasta", "zona", "variable", "tipo", "fuente", "naturaleza"})
_BIND = re.compile(r"(?<!%)%\(([a-z_]+)\)s")
_LITERALS_AND_COMMENTS = re.compile(
    r"""--[^\n]*|/\*.*?\*/|'(?:\\.|''|[^'\\])*'|"(?:\\.|""|[^"\\])*"|`(?:``|[^`])*`""",
    re.DOTALL,
)
_MUTATION = re.compile(
    r"\b(?:insert|update|delete|merge|create|alter|drop|truncate|load|export|import|"
    r"grant|revoke|transform|add|dfs|set|overwrite|directory|msck)\b", re.IGNORECASE,
)
_PAGINATION = re.compile(r"\blimit\s+%\(offset\)s\s*,\s*%\(limit\)s\s*$", re.IGNORECASE)


def supported_filters(config, query_id):
    """Permite al centro de consultas descubrir solo los filtros del SQL instalado."""
    try:
        _, bindings = _query(config, query_id)
    except Unavailable:
        return frozenset()
    return bindings & _FILTERS


def _query(config, query_id):
    if query_id not in _IDS:
        raise Unavailable("Consulta Hive fuera del catálogo.")
    if config.hive_query_dir is None:
        raise Unavailable("Pendiente el directorio de consultas Hive revisadas por el equipo Hadoop.")
    try:
        directory = Path(config.hive_query_dir).resolve(strict=True)
        path = (directory / f"{query_id}.sql").resolve(strict=True)
        if not path.is_relative_to(directory) or not path.is_file() or path.stat().st_size > 64 * 1024:
            raise Unavailable(f"El archivo Hive {query_id}.sql está fuera del contrato de lectura.")
        sql = path.read_text(encoding="utf-8").strip()
    except (OSError, UnicodeError):
        raise Unavailable(f"Pendiente el archivo Hive {query_id}.sql legible en UTF-8.") from None

    structure = _LITERALS_AND_COMMENTS.sub(" ", sql).strip().removesuffix(";").rstrip()
    bindings = frozenset(_BIND.findall(structure))
    if (
        not re.match(r"^(?:select|with)\b", structure, re.IGNORECASE)
        or ";" in structure
        or _MUTATION.search(structure)
        or not re.search(r"\border\s+by\b", structure, re.IGNORECASE)
        or not _PAGINATION.search(structure)
        or bindings - (_FILTERS | {"limit", "offset"})
    ):
        raise Unavailable(f"{query_id}.sql requiere un SELECT de solo lectura con ORDER BY y paginación parametrizada.")
    return sql, bindings


def _connect(config):
    if not config.hive_host:
        raise Unavailable("Pendiente la conexión HiveServer2 del entorno de pruebas Hadoop.")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", config.hive_database):
        raise Unavailable("La base Hive debe ser un identificador simple.")
    try:
        from pyhive import hive
        from thrift.transport.TSocket import TSocket
        from thrift.transport.TTransport import TBufferedTransport
    except ImportError:
        raise Unavailable("Faltan las dependencias opcionales de HiveServer2.") from None

    # PyHive registra el SQL interpolado a nivel INFO. Evita incluir valores en registros.
    logging.getLogger("pyhive.hive").setLevel(logging.WARNING)
    socket = TSocket(config.hive_host, config.hive_port)
    socket.setTimeout(int(config.timeout * 1000))
    return hive.connect(
        database=config.hive_database,
        thrift_transport=TBufferedTransport(socket),
        configuration={"hive.local.time.zone": "UTC"},
    )


def health(config):
    for query_id in _IDS:
        _query(config, query_id)
    with closing(_connect(config)) as connection, closing(connection.cursor()) as cursor:
        cursor.execute("SELECT 1")
        if cursor.fetchone() != (1,):
            raise Unavailable("HiveServer2 no devolvió la comprobación esperada.")
    return "HiveServer2 respondió y H01–H05 están disponibles para consultar. Tablas sin verificar."


def execute(spec, filters, params, config):
    sql, bindings = _query(config, spec.id)
    limit = int(params.get("limit", 100))
    offset = int(params.get("offset", 0))
    if not 1 <= limit <= 1000 or not 0 <= offset <= 10_000:
        raise NoCoverage("Usa un límite entre 1 y 1000 y un desplazamiento entre 0 y 10 000.")
    values = {name: getattr(filters, name) for name in _FILTERS & bindings}
    values.update(limit=limit, offset=offset)
    # Hive no almacena una zona horaria por TIMESTAMP, la sesión y los límites son UTC.
    for name in ("desde", "hasta"):
        if values.get(name) is not None:
            values[name] = values[name].replace(tzinfo=None)
    with closing(_connect(config)) as connection, closing(connection.cursor()) as cursor:
        cursor.arraysize = limit
        cursor.execute(sql, values)
        columns = [column[0] for column in cursor.description]
        if len(set(columns)) != len(columns):
            raise Unavailable(f"{spec.id}.sql debe usar nombres de columna únicos.")
        rows = [dict(zip(columns, row, strict=True)) for row in cursor.fetchmany(limit)]
    ignored = sorted(filters.active().keys() - bindings)
    return rows, {"filtros_no_aplicables": ignored, "motor_ejecucion": "HiveServer2"}
