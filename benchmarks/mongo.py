"""Adaptador de SOLO LECTURA para experimentos; configuración por entorno."""
import os
from datetime import timedelta, timezone
from decimal import Decimal, localcontext

from bson import ObjectId
from bson.decimal128 import Decimal128
from pymongo import MongoClient
from pymongo.errors import PyMongoError

from benchmarks.semantica import CAMPOS_POBLACION, DIMENSIONES, Huella, normalizar_filtros, texto_decimal
from spark.consultas.S01 import instante_utc


def conectar(timeout_ms=3000):
    uri, base = os.environ.get("MONGO_URI"), os.environ.get("SMARTCITY_BENCH_DB")
    coleccion = os.environ.get("SMARTCITY_BENCH_COLLECTION", "lecturas")
    if not uri or not base or not coleccion or base in ("admin", "config", "local"):
        raise ValueError("Defina MONGO_URI, SMARTCITY_BENCH_DB y una colección de datos")
    cliente = MongoClient(uri, serverSelectionTimeoutMS=timeout_ms, connectTimeoutMS=timeout_ms,
                          socketTimeoutMS=120000, tz_aware=True)
    try:
        cliente.admin.command("ping")
        if coleccion not in cliente[base].list_collection_names():
            raise ValueError("La colección solicitada no existe")
        return cliente, cliente[base][coleccion]
    except (PyMongoError, ValueError) as exc:
        cliente.close()
        # Nunca incluir str(exc): el driver puede mostrar URI, usuarios o topología.
        raise ValueError(f"MongoDB no disponible o colección inaccesible ({type(exc).__name__})") from None


def normalizar_documento(doc, base, coleccion):
    """Conversión estricta experimental, sin limpieza, deduplicación ni float."""
    r = {k: doc.get(k) for k in CAMPOS_POBLACION}
    for k in set(CAMPOS_POBLACION) - {"valor", "fecha_utc", "sintetico"}:
        if not isinstance(r[k], str) or not r[k].strip():
            raise ValueError(f"Campo MongoDB inválido: {k}")
    if type(r["sintetico"]) is not bool:
        raise ValueError("Campo MongoDB inválido: sintetico")
    fecha = r["fecha_utc"]
    if not hasattr(fecha, "tzinfo"):
        raise ValueError("fecha_utc debe ser BSON Date")
    fecha = fecha.replace(tzinfo=timezone.utc) if fecha.tzinfo is None else fecha.astimezone(timezone.utc)
    r["fecha_utc"] = fecha.isoformat(timespec="microseconds").replace("+00:00", "Z")
    valor = r["valor"]
    if isinstance(valor, Decimal128):
        valor = valor.to_decimal()
    elif type(valor) is int:
        valor = Decimal(valor)
    else:
        raise ValueError("El benchmark exige Decimal128 o entero exacto; no convierte double")
    with localcontext() as c:
        c.prec = 60
        if not valor.is_finite() or abs(valor) >= Decimal("1000000000000") or valor != valor.quantize(Decimal(".000001")):
            raise ValueError("valor no representable exactamente en decimal(18,6)")
    r["valor"] = texto_decimal(valor, 6)
    identidad = doc.get("_id")
    tipo = "objectid" if isinstance(identidad, ObjectId) else "string" if type(identidad) is str else None
    if tipo is None:
        raise ValueError("Identificador BSON sin mapeo experimental aprobado")
    r["lectura_id"] = f"mongo:{base}.{coleccion}:{tipo}:{identidad}"
    return r


def documentos(coleccion):
    proyeccion = {k: 1 for k in CAMPOS_POBLACION}
    with coleccion.find({}, proyeccion, batch_size=2000) as cursor:
        for doc in cursor:
            yield normalizar_documento(doc, coleccion.database.name, coleccion.name)


def huella_coleccion(coleccion):
    h = Huella()
    for r in documentos(coleccion):
        h.agregar({k: r[k] for k in CAMPOS_POBLACION})
    return h.resultado()


def _limite_bson(valor):
    fecha = instante_utc(valor)
    # BSON Date tiene milisegundos: ceil para conservar [desde,hasta) incluso
    # cuando el usuario pasa un límite que cae entre dos milisegundos BSON.
    resto = fecha.microsecond % 1000
    return fecha + timedelta(microseconds=1000-resto) if resto else fecha


def pipeline(caso, filtros):
    f = normalizar_filtros(caso, filtros)
    match = {k: v for k, v in f.items() if k not in ("desde", "hasta") and v is not None}
    fechas = {op: _limite_bson(f[k]) for k, op in (("desde", "$gte"), ("hasta", "$lt")) if f[k]}
    if fechas:
        match["fecha_utc"] = fechas
    pasos = [{"$match": match}]
    if caso == "sensores":
        return pasos + [{"$group": {"_id": "$sensor_id", "cantidad_lecturas": {"$sum": 1}}},
            {"$project": {"_id": 0, "sensor_id": "$_id", "cantidad_lecturas": 1}},
            {"$sort": {"cantidad_lecturas": -1, "sensor_id": 1}}]
    claves = {k: "$" + k for k in DIMENSIONES}
    claves["periodo_inicio"] = {"$dateTrunc": {"date": "$fecha_utc", "unit": "day", "timezone": "UTC"}}
    return pasos + [{"$group": {"_id": claves, "cantidad_lecturas": {"$sum": 1},
        "valor_promedio": {"$avg": {"$toDecimal": "$valor"}},
        "valor_minimo": {"$min": {"$toDecimal": "$valor"}},
        "valor_maximo": {"$max": {"$toDecimal": "$valor"}}}},
        {"$project": {"_id": 0, **{k: "$_id." + k for k in claves},
            "cantidad_lecturas": 1, "valor_promedio": 1, "valor_minimo": 1, "valor_maximo": 1}},
        {"$sort": {k: 1 for k in ["periodo_inicio", *DIMENSIONES]}}]
