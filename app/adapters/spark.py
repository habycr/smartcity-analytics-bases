"""Consume publicaciones Spark locales aprobadas, sin iniciar una JVM en la UI."""

import json
import re
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from app.contracts import NoCoverage, Unavailable

VERSION = "smartcity.spark.salidas.v1"
RUN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,79}")
DECIMAL = re.compile(r"decimal\(([0-9]+),([0-9]+)\)")
APPROVED_IDS = frozenset({"S01", "S02", "S03", "S04", "S05", "S06", "S07", "S08", "S09", "S10"})
SORT = {
    "S02": (("cantidad_eventos", "descending"), ("zona_id", "ascending")),
    "S08": (("cantidad_eventos", "descending"), ("categoria", "ascending")),
    "S01": (("cantidad_lecturas", "descending"), ("sensor_id", "ascending")),
    "S03": (("periodo_inicio", "ascending"),),
    "S05": (("posicion", "ascending"), ("zona_id", "ascending")),
    "S06": (("periodo_inicio", "ascending"),),
    "S07": (("fecha_utc", "ascending"), ("lectura_id", "ascending")),
}
_DEFAULT_RUNS = Path(__file__).resolve().parents[2] / "spark" / "salidas" / "dashboard-demo"


def _paths(config, mode):
    if mode == "Demo":
        root = config.spark_demo_runs or _DEFAULT_RUNS
        return root, config.spark_demo_approved or root / "aprobados.json"
    if config.spark_runs is None or config.spark_approved is None:
        raise Unavailable("Configura la raíz de resultados Spark y el mapa de ejecuciones aprobadas.")
    return config.spark_runs, config.spark_approved


def _document(path):
    if path.is_symlink() or path.stat().st_size > 262_144:
        raise ValueError("Documento de publicación fuera del contrato.")
    return json.loads(path.read_text(encoding="utf-8"))


def _utc(text):
    value = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if value.utcoffset() != timedelta(0):
        raise ValueError("Se exige UTC.")
    return value.astimezone(timezone.utc)


def _approved(config, mode):
    root, path = _paths(config, mode)
    if not path.is_file() or not root.is_dir():
        raise Unavailable("Todavía no hay publicaciones Spark aprobadas para este modo.")
    runs = _document(path)
    if not isinstance(runs, dict) or not runs or any(
        key not in APPROVED_IDS or not isinstance(value, str) or not RUN.fullmatch(value)
        for key, value in runs.items()
    ):
        raise ValueError("Mapa de ejecuciones aprobadas inválido.")
    return root, runs


def _manifest(folder, query, mode):
    if folder.is_symlink():
        raise ValueError("La publicación debe ser un directorio propio.")
    data = _document(folder / "manifiesto.json")
    expected_query = query if query is not None else data.get("consulta")
    if (data.get("version_contrato") != VERSION or data.get("estado") != "COMPLETADO" or
            data.get("motor") != "Apache Spark" or expected_query not in APPROVED_IDS or
            data.get("consulta") != expected_query or
            data.get("run_id") != folder.name or type(data.get("cantidad_resultados")) is not int or
            data["cantidad_resultados"] < 0 or data.get("formato") != ["parquet", "jsonl"] or
            data.get("ruta_resultados") != {"parquet": "parquet", "jsonl": "jsonl"}):
        raise ValueError("Publicación fuera del contrato Spark.")
    if (not isinstance(data.get("snapshot_id"), str) or not data["snapshot_id"].strip() or
            len(data["snapshot_id"]) > 160 or "://" in data["snapshot_id"] or
            any(char in data["snapshot_id"] for char in "\r\n")):
        raise ValueError("Falta la referencia al snapshot.")
    _utc(data["fecha_ejecucion_utc"])
    for key in ("filtros", "parametros"):
        if not isinstance(data.get(key), dict) or any(
            value is not None and type(value) not in (str, int, float, bool) for value in data[key].values()
        ):
            raise ValueError("Metadatos fuera del contrato Spark.")
    if mode == "Demo" and expected_query != "S10" and data["filtros"].get("sintetico") is not True:
        raise ValueError("El modo demo requiere ejecuciones identificadas como sintéticas.")
    return data


def _spark_schema(data):
    primitive = {"string": pa.string(), "boolean": pa.bool_(), "integer": pa.int32(),
                 "long": pa.int64(), "double": pa.float64(), "timestamp": pa.timestamp("us", "UTC")}
    schema = data["esquema_salida"]
    if schema.get("type") != "struct" or not schema["fields"]:
        raise ValueError("Esquema Spark inválido.")
    fields = []
    for field in schema["fields"]:
        name, kind = field["name"], field["type"]
        match = DECIMAL.fullmatch(kind)
        if not isinstance(name, str) or not name or kind not in primitive and not match:
            raise ValueError("Campo de Spark fuera del contrato.")
        dtype = pa.decimal128(*map(int, match.groups())) if match else primitive[kind]
        fields.append(pa.field(name, dtype))
    result = pa.schema(fields)
    if len(set(result.names)) != len(fields):
        raise ValueError("Columnas Spark duplicadas.")
    return result


def _normalize_arrow(schema, declared):
    if schema.names != declared.names:
        raise ValueError("Columnas Parquet distintas de las declaradas.")
    for field, expected in zip(schema, declared, strict=True):
        actual = field.type
        if pa.types.is_timestamp(expected.type):
            if not pa.types.is_timestamp(actual) or actual.tz not in (None, "UTC"):
                raise ValueError("Timestamp Parquet fuera del contrato UTC.")
        elif actual != expected.type:
            raise ValueError("Tipo Parquet distinto del esquema publicado.")


def _parts(folder, pattern):
    files = sorted(folder.glob(pattern))
    if folder.is_symlink() or any(file.is_symlink() or not file.is_file() for file in files):
        raise ValueError("Archivo de publicación no válido.")
    return files


def _parquet_batches(files, schema, expected_count):
    found = 0
    for file in files:
        with closing(pq.ParquetFile(file)) as part:
            _normalize_arrow(part.schema_arrow, schema)
            found += part.metadata.num_rows
            for batch in part.iter_batches(batch_size=2048):
                yield pa.Table.from_batches([batch]).cast(schema)
    if found != expected_count:
        raise ValueError("Cantidad Parquet distinta de la publicada.")


def _typed(value, dtype):
    if value is None:
        return None
    if pa.types.is_decimal(dtype):
        if not isinstance(value, str) or not re.fullmatch(r"-?(0|[1-9][0-9]*)(\.[0-9]+)?", value):
            raise ValueError("Decimal JSONL fuera del contrato.")
        number = Decimal(value)
        integer = max(number.adjusted() + 1, 0) if number else 0
        if -number.as_tuple().exponent > dtype.scale or integer > dtype.precision - dtype.scale:
            raise ValueError("Precisión decimal superior al esquema.")
        return number
    if pa.types.is_timestamp(dtype):
        if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z", value):
            raise ValueError("Timestamp JSONL fuera del contrato UTC.")
        return _utc(value)
    expected = {pa.string(): str, pa.bool_(): bool, pa.int32(): int, pa.int64(): int, pa.float64(): float}[dtype]
    if type(value) is not expected and not (expected is float and type(value) is int):
        raise ValueError("Tipo JSONL distinto del esquema publicado.")
    return value


def _json_batches(files, schema, count):
    seen = 0
    batch = []
    for path in files:
        with path.open(encoding="utf-8") as file:
            for line in file:
                if len(line) > 262_144:
                    raise ValueError("Fila JSONL demasiado grande.")
                row = json.loads(line)
                if row.keys() != set(schema.names):
                    raise ValueError("Fila JSONL con columnas inesperadas.")
                seen += 1
                batch.append({field.name: _typed(row[field.name], field.type) for field in schema})
                if len(batch) == 2048:
                    yield pa.Table.from_pylist(batch, schema=schema)
                    batch.clear()
    if seen != count:
        raise ValueError("Cantidad JSONL distinta de la publicada.")
    if batch:
        yield pa.Table.from_pylist(batch, schema=schema)


def _matches(filters, params, manifest):
    keys = {"zona": "zona_id", "tipo": "tipo_sensor"}
    requested = {}
    for key, value in filters.active().items():
        if key == "naturaleza":
            requested["sintetico"] = {"sintetico": True, "real": False, "desconocido": "desconocido"}[value]
        else:
            requested[keys.get(key, key)] = value
    actual = {key: _utc(value) if key in {"desde", "hasta"} else value
              for key, value in manifest["filtros"].items() if value is not None}
    same_params = all(manifest["parametros"].get(key) == value for key, value in params.items()
                      if key not in {"limit", "offset", "solo_anomalias"} and value is not None)
    return requested == actual and same_params


def execute(spec, filters, params, config, mode):
    if spec.id not in APPROVED_IDS:
        raise Unavailable("Pendiente la consulta Spark y su contrato de entrada del equipo.")
    root, runs = _approved(config, mode)
    if spec.id not in runs:
        raise Unavailable("Todavía no hay una ejecución aprobada para esta consulta.")
    return read_run(root / runs[spec.id], spec, filters, params, mode)


def validated_batches(folder, query, mode):
    """Abre una publicación y valida esquema/conteo al consumir sus lotes."""
    data = _manifest(folder, query, mode)
    schema = _spark_schema(data)
    parquet_folder = folder / "parquet"
    files = _parts(parquet_folder, "part-*.parquet")
    if files:
        batches = _parquet_batches(files, schema, data["cantidad_resultados"])
        output_format = "Parquet"
    else:
        if parquet_folder.exists():
            raise ValueError("Directorio Parquet presente sin particiones.")
        files = _parts(folder / "jsonl", "part-*.json")
        if not files and not (folder / "jsonl" / "_SUCCESS").is_file():
            raise ValueError("La publicación carece de particiones comprobables.")
        batches = _json_batches(files, schema, data["cantidad_resultados"])
        output_format = "JSONL"
    return data, schema, batches, output_format


def read_run(folder, spec, filters, params, mode):
    data, schema, batches, output_format = validated_batches(folder, spec.id, mode)
    offset, limit = params["offset"], params["limit"]
    if offset + limit > 10_250:
        raise NoCoverage("Acota la búsqueda para paginar la ejecución Spark.")
    ranking = [key for key in SORT.get(spec.id, ()) if key[0] in schema.names]
    ranking += [(name, "ascending") for name in schema.names if name not in {key[0] for key in ranking}]
    page = pa.Table.from_batches([], schema=schema)
    selected_count = 0
    for batch in batches:
        if mode == "Demo" and spec.id == "S10":
            for row in batch.select(("run_id_origen", "filtros_json")).to_pylist():
                if row["run_id_origen"] and json.loads(row["filtros_json"]).get("sintetico") is not True:
                    raise ValueError("El consolidado demo contiene una referencia sin naturaleza sintética declarada.")
        if spec.id == "S07" and params.get("solo_anomalias"):
            batch = batch.filter(pc.equal(batch["es_anomalia"], True))
        selected_count += len(batch)
        combined = pa.concat_tables([page, batch])
        page = combined.take(pc.sort_indices(combined, sort_keys=ranking)[:offset + limit])
    metadata = {
        "columns": schema.names, "total": selected_count, "historico": not _matches(filters, params, data),
        "run_id": data["run_id"], "snapshot_id": data["snapshot_id"], "formato": output_format,
        "fecha_ejecucion_utc": data["fecha_ejecucion_utc"], "filtros_publicados": data["filtros"],
        "parametros_publicados": data["parametros"], "filas_publicadas": data["cantidad_resultados"],
    }
    return page.slice(offset, limit).to_pylist(), metadata


def health(config, mode):
    root, runs = _approved(config, mode)
    for query, run in runs.items():
        _manifest(root / run, query, mode)
    return f"{len(runs)} manifiestos Spark completados. Esquema y conteo se validan al consultar."
