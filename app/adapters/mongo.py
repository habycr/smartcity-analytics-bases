"""Consultas de lectura sobre el contrato documental de SmartCity Analytics."""

from contextlib import closing
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation

from app.contracts import NoCoverage, Unavailable


_COLLECTIONS = {
    "Q01": "lecturas",
    "Q02": "lecturas",
    "Q03": "lecturas",
    "Q04": "eventos",
    "Q05": "alertas",
    "Q06": "lecturas",
    "Q07": "lecturas",
    "Q08": "incidentes",
    "Q09": "lecturas",
    "Q10": "lecturas",
}

_COMMON_FILTERS = {"desde", "hasta", "zona", "fuente", "naturaleza"}
SUPPORTED_FILTERS = {
    query_id: _COMMON_FILTERS | ({"variable", "tipo"} if collection == "lecturas" else
                                 {"variable"} if collection == "alertas" else set())
    for query_id, collection in _COLLECTIONS.items()
}

_READING_FIELDS = ("sensor_id", "zona_id", "tipo_sensor", "variable", "valor", "unidad", "fecha_utc")
_EVENT_FIELDS = ("_id", "sensor_id", "zona_id", "lectura_id", "categoria", "severidad", "fecha_utc")
_PROJECT = {
    "Q01": dict.fromkeys(_READING_FIELDS, 1) | {"_id": 0},
    "Q02": dict.fromkeys(_READING_FIELDS, 1) | {"_id": 0},
    "Q04": dict.fromkeys(_EVENT_FIELDS, 1),
    "Q10": dict.fromkeys(("_id", *_READING_FIELDS), 1),
}

_COUNT = {"$sum": 1}
_AVERAGE = {"promedio": {"$avg": "$valor"}, "cantidad": _COUNT}
_GROUPS = {
    "Q03": (
        ("variable", "unidad"),
        {"minimo": {"$min": "$valor"}, "maximo": {"$max": "$valor"}, "cantidad": _COUNT},
        {"variable": 1, "unidad": 1},
    ),
    "Q05": (("zona_id",), {"cantidad_alertas": _COUNT}, {"cantidad_alertas": -1, "zona_id": 1}),
    "Q06": (("zona_id", "variable", "unidad"), _AVERAGE, {"zona_id": 1, "variable": 1, "unidad": 1}),
    "Q07": (
        ("tipo_sensor", "variable", "unidad"), _AVERAGE, {"tipo_sensor": 1, "variable": 1, "unidad": 1},
    ),
    "Q08": (("categoria",), {"cantidad_incidentes": _COUNT}, {"cantidad_incidentes": -1, "categoria": 1}),
    "Q09": (
        ("dia", "zona_id", "variable", "unidad"), _AVERAGE, {"dia": 1, "zona_id": 1, "variable": 1, "unidad": 1},
    ),
}


def _client(config):
    if not config.mongo_uri or not config.mongo_db:
        raise Unavailable("Configura la URI de lectura y la base MongoDB.")
    try:
        from pymongo import MongoClient
    except ImportError:
        raise Unavailable("Falta la dependencia PyMongo.") from None
    timeout_ms = int(config.timeout * 1000)
    return MongoClient(config.mongo_uri, tz_aware=True, timeoutMS=timeout_ms, serverSelectionTimeoutMS=timeout_ms)


def _text(value):
    if value is None:
        return None
    if not isinstance(value, str):
        raise NoCoverage("Los filtros de texto deben recibirse como cadenas.")
    return value.strip() or None


def _numeric(value):
    from bson.decimal128 import Decimal128

    try:
        number = Decimal(str(value))
        if number.is_finite():
            return Decimal128(number)
    except (InvalidOperation, OverflowError, ValueError):
        pass
    raise NoCoverage("Los límites de valor deben ser números finitos compatibles con Decimal128.")


def _criteria(query_id, collection, filters, params):
    match = {}
    ignored = []
    bounds = {operator: value for operator, value in (("$gte", filters.desde), ("$lt", filters.hasta)) if value is not None}
    if query_id in {"Q02", "Q09"} and len(bounds) != 2:
        raise NoCoverage("La consulta requiere ambas fechas del período UTC.")
    if bounds:
        match["fecha_utc"] = bounds

    for key, value in (("zona_id", filters.zona), ("fuente", filters.fuente), ("sensor_id", params.get("sensor_id"))):
        if value := _text(value):
            match[key] = value
    if query_id == "Q01" and "sensor_id" not in match:
        raise NoCoverage("Q01 requiere el identificador de un sensor.")

    if filters.naturaleza == "real":
        match["sintetico"] = False
    elif filters.naturaleza == "sintetico":
        match["sintetico"] = True
    elif filters.naturaleza == "desconocido":
        match["sintetico"] = None

    optional = (
        ("variable", "variable", filters.variable, {"lecturas", "alertas"}),
        ("unidad", "unidad", params.get("unidad"), {"lecturas", "alertas"}),
        ("tipo_sensor", "tipo", filters.tipo, {"lecturas"}),
        ("categoria", "categoria", params.get("categoria"), {"eventos", "incidentes"}),
    )
    for field, name, value, valid_collections in optional:
        if value := _text(value):
            if collection in valid_collections:
                match[field] = value
            else:
                ignored.append(name)
    if query_id == "Q09" and not {"variable", "unidad"}.issubset(match):
        raise NoCoverage("Q09 requiere una variable y su unidad.")
    if query_id == "Q04":
        match["severidad"] = "critica"

    ranges = {"valor_min": "$gte", "valor_max": "$lte"}
    if query_id == "Q10":
        ranges["umbral"] = "$gt"
    for name, operator in ranges.items():
        value = params.get(name)
        if value is not None and value != "":
            if collection in {"lecturas", "alertas"}:
                match.setdefault("valor", {})[operator] = _numeric(value)
            else:
                ignored.append(name)
    return match, ignored


def _pipeline(query_id, match, limit, offset):
    dimensions, measures, order = _GROUPS[query_id]
    by = {name: f"${name}" for name in dimensions + ("fuente", "sintetico")}
    if "unidad" in dimensions:
        # La etiqueta canónica EPA no homologa las mediciones LC y 25 °C.
        by["unidad_original"] = "$procedencia.unidad_original"
        order = order | {"unidad_original": 1}
    if query_id == "Q09":
        by["dia"] = {"$dateToString": {"format": "%Y-%m-%d", "date": "$fecha_utc", "timezone": "UTC"}}
    projection = {name: f"$_id.{name}" for name in by} | dict.fromkeys(measures, 1) | {"_id": 0}
    return [
        {"$match": match},
        {"$group": {"_id": by, **measures}},
        {"$project": projection},
        {"$sort": order | {"fuente": 1, "sintetico": 1}},
        *([{"$skip": offset}] if offset else []),
        {"$limit": limit},
    ]


def _find(collection, query_id, match, limit, offset, timeout_ms):
    projection = _PROJECT[query_id] | {"fuente": 1, "sintetico": 1}
    order = [("fecha_utc", 1)]
    if query_id == "Q02":
        order.append(("sensor_id", 1))
    order.append(("_id", 1))
    return collection.find(match, projection, sort=order, skip=offset, limit=limit, max_time_ms=timeout_ms)


def _row(document):
    from bson import ObjectId
    from bson.decimal128 import Decimal128

    row = dict(document)
    for name, value in row.items():
        if isinstance(value, Decimal128):
            row[name] = value.to_decimal()
        elif isinstance(value, ObjectId):
            row[name] = str(value)
        elif isinstance(value, datetime):
            row[name] = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    flag = row.get("sintetico")
    row["naturaleza"] = "sintetico" if flag is True else "real" if flag is False else "desconocido"
    return row


def health(config):
    required = set(_COLLECTIONS.values())
    with _client(config) as client:
        database = client[config.mongo_db]
        database.command("ping")
        present = set(database.list_collection_names(filter={"name": {"$in": sorted(required)}}))
    if missing := required - present:
        raise Unavailable(f"Conexión activa. Faltan colecciones: {', '.join(sorted(missing))}.")
    return "Conexión disponible. Las cuatro colecciones esperadas están presentes."


def execute(spec, filters, params, config):
    if spec.id not in _COLLECTIONS:
        raise Unavailable("Consulta MongoDB fuera del catálogo.")
    limit = int(params.get("limit", 100))
    offset = int(params.get("offset", 0))
    if not 1 <= limit <= 1000 or not 0 <= offset <= 10_000:
        raise NoCoverage("Usa un límite entre 1 y 1000 y un desplazamiento entre 0 y 10 000.")
    collection_name = _COLLECTIONS[spec.id]
    match, ignored = _criteria(spec.id, collection_name, filters, params)
    timeout_ms = int(config.timeout * 1000)
    with _client(config) as client:
        database = client[config.mongo_db]
        if collection_name not in database.list_collection_names(filter={"name": collection_name}):
            raise Unavailable(f"Falta la colección esperada {collection_name}.")
        collection = database[collection_name]
        if spec.id in _GROUPS:
            pipeline = _pipeline(spec.id, match, limit, offset)
            cursor = collection.aggregate(pipeline, maxTimeMS=timeout_ms, batchSize=limit)
        else:
            cursor = _find(collection, spec.id, match, limit, offset, timeout_ms)
        with closing(cursor):
            rows = [_row(document) for document in cursor]
    return rows, {"coleccion": collection_name, "filtros_no_aplicables": ignored}
