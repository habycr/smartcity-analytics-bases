"""Poblaciones y resultados equivalentes; huellas distribuidas sin collect masivo."""
import hashlib
import json
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP, localcontext

from pyspark.sql import functions as F, types as T

from spark.contrato import ESQUEMA_LECTURAS, exigir_utc, validar_lecturas
from spark.consultas.S01 import instante_utc, sensores_mas_informacion
from spark.consultas.S03 import evolucion_temporal
from spark.consultas.S07 import _seleccionar

DIMENSIONES = ["zona_id", "tipo_sensor", "variable", "unidad", "fuente", "sintetico"]
# Los identificadores internos de lectura no son claves de estas operaciones.
CAMPOS_POBLACION = sorted(set(ESQUEMA_LECTURAS.names) - {"lectura_id"})


def normalizar_filtros(caso, filtros):
    if caso not in ("sensores", "diaria"):
        raise ValueError("Caso desconocido")
    permitidos = {"desde", "hasta", "zona_id", "sintetico"}
    if caso == "diaria":
        permitidos |= {"variable", "tipo_sensor"}
    if not isinstance(filtros, dict) or set(filtros) - permitidos:
        raise ValueError("Filtros incompatibles con el caso")
    salida = {k: filtros.get(k) for k in sorted(permitidos)}
    for k in ("desde", "hasta"):
        d = instante_utc(salida[k])
        salida[k] = d.isoformat().replace("+00:00", "Z") if d else None
    if salida["desde"] and salida["hasta"]:
        # Comparar instantes, no representaciones con precisión fraccional distinta.
        if instante_utc(salida["desde"]) >= instante_utc(salida["hasta"]):
            raise ValueError("desde debe ser anterior a hasta")
    for k in permitidos - {"desde", "hasta", "sintetico"}:
        if salida[k] is not None and (not isinstance(salida[k], str) or not salida[k].strip()):
            raise ValueError(f"Filtro inválido: {k}")
    if salida["sintetico"] is not None and type(salida["sintetico"]) is not bool:
        raise ValueError("sintetico debe ser booleano")
    return salida


def canonico(objeto):
    return json.dumps(objeto, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


class Huella:
    """Multiconjunto: conteo y cuatro sumas de bloques SHA-256 de 64 bits.

    Sensible a duplicados; independiente de orden/particiones. No sustituye un
    snapshot transaccional ni constituye una prueba matemática sin colisiones.
    """
    def __init__(self):
        self.filas, self.sumas = 0, [0] * 4

    def agregar(self, objeto):
        h = hashlib.sha256(canonico(objeto).encode("utf-8")).hexdigest()
        self.filas += 1
        for i in range(4):
            self.sumas[i] += int(h[16*i:16*(i+1)], 16)

    def resultado(self):
        return {"filas": self.filas, "sumas_sha256": [str(x) for x in self.sumas]}


def texto_decimal(valor, escala):
    with localcontext() as c:
        c.prec = 60
        d = valor.quantize(Decimal(1).scaleb(-escala), rounding=ROUND_HALF_UP)
        # Spark escribe el cero decimal sin signo.
        return format(abs(d) if d == 0 else d, "f")


def json_intercambio(df):
    exigir_utc(df)
    campos = []
    for c in sorted(df.schema, key=lambda x: x.name):
        col = F.col(c.name)
        if isinstance(c.dataType, T.DecimalType):
            col = col.cast("string")
        elif isinstance(c.dataType, T.TimestampType):
            col = F.date_format(col, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")
        campos.append(col.alias(c.name))
    return df.select(*campos)


def huella_df(df, poblacion=False):
    if poblacion:
        df = df.select(*CAMPOS_POBLACION)
    texto = F.to_json(F.struct(*[F.col(k) for k in sorted(df.columns)]), {"ignoreNullFields": "false"})
    h = json_intercambio(df).select(F.sha2(texto, 256).alias("h"))
    agregados = [F.count(F.lit(1)).alias("filas")]
    agregados += [F.coalesce(F.sum(F.conv(F.substring("h", 16*i+1, 16), 16, 10).cast("decimal(38,0)")),
                           F.lit(0)).alias(f"s{i}") for i in range(4)]
    r = h.agg(*agregados).first()  # Una fila escalar; nunca el dataset.
    return {"filas": r.filas, "sumas_sha256": [str(r[f"s{i}"]) for i in range(4)]}


def operacion_spark(df, caso, filtros, modo="dataframe"):
    filtros = normalizar_filtros(caso, filtros)
    if modo == "dataframe":
        return (sensores_mas_informacion(df, **filtros) if caso == "sensores" else
                evolucion_temporal(df, granularidad="dia", **filtros))
    if modo != "sql" or caso != "diaria":
        raise ValueError("El modo SQL corresponde a diaria")
    import uuid
    nombre = "benchmark_" + uuid.uuid4().hex
    _seleccionar(df, **filtros).createOrReplaceTempView(nombre)
    try:
        return df.sparkSession.sql(f"""
            SELECT date_trunc('DAY',fecha_utc) AS periodo_inicio,
                   zona_id,tipo_sensor,variable,unidad,fuente,sintetico,
                   count(*) AS cantidad_lecturas,avg(valor) AS valor_promedio,
                   min(valor) AS valor_minimo,max(valor) AS valor_maximo
            FROM {nombre}
            GROUP BY date_trunc('DAY',fecha_utc),zona_id,tipo_sensor,variable,unidad,fuente,sintetico
            ORDER BY periodo_inicio,zona_id,tipo_sensor,variable,unidad,fuente,sintetico
        """)
    finally:
        df.sparkSession.catalog.dropTempView(nombre)


def normalizar_resultado_mongo(doc, caso):
    r = dict(doc)
    if caso == "diaria":
        fecha = r["periodo_inicio"]
        fecha = fecha.replace(tzinfo=timezone.utc) if fecha.tzinfo is None else fecha.astimezone(timezone.utc)
        r["periodo_inicio"] = fecha.isoformat(timespec="microseconds").replace("+00:00", "Z")
        for k, escala in (("valor_promedio", 10), ("valor_minimo", 6), ("valor_maximo", 6)):
            v = r[k].to_decimal() if hasattr(r[k], "to_decimal") else Decimal(r[k])
            r[k] = texto_decimal(v, escala)
    return r
