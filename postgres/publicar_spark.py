"""Publica agregados Spark validados con transacción e identidad por ejecución."""

import argparse
import hashlib
import json
import os
import re
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import SpooledTemporaryFile

_SERIE = ("zona_id", "tipo_sensor", "variable", "unidad", "fuente", "sintetico")
_TEMPORAL = ("periodo_inicio", *_SERIE)
_KEYS = {
    "S01": ("sensor_id",),
    "S03": _TEMPORAL,
    "S04": ("zona_id", "fuente", "sintetico"),
    "S05": ("zona_id", "fuente", "sintetico"),
    "S06": _TEMPORAL,
    "S09": ("mes", "hora", *_SERIE),
    "S10": ("consulta",),
}
_MANIFEST_FIELDS = (
    "version_contrato", "run_id", "consulta", "snapshot_id", "motor", "version_motor",
    "fecha_ejecucion_utc", "cantidad_resultados", "esquema_salida", "parametros", "filtros",
    "metodo_analitico", "estado",
)
_MAX_ROWS = 100_000


def _json(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True, allow_nan=False)


def _chunks(source, size):
    batch = []
    for line in source:
        batch.append(tuple(json.loads(line)))
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


def _store(conn, manifest, rows):
    """Persiste filas que ya provienen de la publicación validada."""
    from psycopg2.extras import execute_values

    query_id = manifest["consulta"]
    if query_id not in _KEYS:
        raise ValueError("La publicación PostgreSQL admite solamente agregados autorizados.")
    count = manifest["cantidad_resultados"]
    if type(count) is not int or not 0 <= count <= _MAX_ROWS:
        raise ValueError("El conteo de agregados excede el límite de publicación.")
    run_id = manifest["run_id"]
    if not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,79}", run_id):
        raise ValueError("Identificador de publicación inválido.")
    keys = _TEMPORAL if query_id == "S05" and manifest["parametros"].get("perfil_movilidad") else _KEYS[query_id]
    if query_id == "S09" and manifest["parametros"].get("perfil") == "mes":
        keys = tuple(name for name in keys if name != "hora")
    fields = {field["name"]: field["nullable"] for field in manifest["esquema_salida"]["fields"]}
    if not set(keys) <= fields.keys():
        raise ValueError("El esquema no contiene la clave analítica.")
    manifest_json = _json({field: manifest[field] for field in _MANIFEST_FIELDS})
    row_keys, row_digests = set(), []
    with SpooledTemporaryFile(max_size=4 * 1024 * 1024, mode="w+t", encoding="utf-8") as spool:
        for row in rows:
            if len(row_digests) == count or fields.keys() != row.keys():
                raise ValueError("Conteo o esquema de datos distinto del manifiesto.")
            if any(row[name] is None for name, nullable in fields.items() if not nullable):
                raise ValueError("La publicación contiene un nulo fuera de contrato.")
            if any(row[name] is None for name in keys):
                raise ValueError("La clave analítica contiene un nulo.")
            for unit_name in fields.keys() & {"unidad", "unidad_x", "unidad_y"}:
                unit = row[unit_name]
                if unit is not None and (
                    not isinstance(unit, str) or not unit.strip() or len(unit) > 80 or not unit.isprintable()
                ):
                    raise ValueError("Unidad de medición inválida.")
            key = hashlib.sha256(_json([row[name] for name in keys]).encode()).hexdigest()
            if key in row_keys:
                raise ValueError("La publicación contiene claves analíticas duplicadas.")
            row_keys.add(key)
            payload = _json(row)
            row_digests.append(hashlib.sha256(payload.encode()).digest())
            spool.write(_json([run_id, key, payload]) + "\n")
        if len(row_digests) != count:
            raise ValueError("El número de agregados no coincide con el manifiesto.")
        digest = hashlib.sha256(manifest_json.encode())
        for row_digest in sorted(row_digests):
            digest.update(row_digest)
        fingerprint = digest.hexdigest()
        spool.seek(0)

        with conn, conn.cursor() as cursor:
            cursor.execute("""
                INSERT INTO dashboard_spark.ejecucion
                    (run_id, consulta, snapshot_id, cantidad, sha256, manifiesto)
                VALUES (%s,%s,%s,%s,%s,%s::jsonb)
                ON CONFLICT (run_id) DO NOTHING
                RETURNING run_id
            """, (run_id, query_id, manifest["snapshot_id"], count, fingerprint, manifest_json))
            inserted = cursor.fetchone() is not None
            if inserted:
                for batch in _chunks(spool, 1000):
                    execute_values(cursor, """
                        INSERT INTO dashboard_spark.agregado (run_id, clave_sha256, datos)
                        VALUES %s
                    """, batch, template="(%s,%s,%s::jsonb)", page_size=1000)
            else:
                cursor.execute("SELECT sha256 FROM dashboard_spark.ejecucion WHERE run_id=%s", (run_id,))
                if cursor.fetchone() != (fingerprint,):
                    raise ValueError("El run_id ya existe con una publicación distinta.")
            cursor.execute("SELECT COUNT(*) FROM dashboard_spark.agregado WHERE run_id=%s", (run_id,))
            if cursor.fetchone() != (count,):
                raise ValueError("El conteo de PostgreSQL no coincide con el manifiesto.")
    return inserted


def _exact(value):
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
    return value


def publicar_run(ruta, conn):
    """Valida la publicación de Spark por lotes y conserva precisión en JSON."""
    from app.adapters.spark import validated_batches

    manifest, _, batches, _ = validated_batches(Path(ruta), None, "Conectado")
    rows = ({key: _exact(value) for key, value in row.items()}
            for batch in batches for row in batch.to_pylist())
    return _store(conn, manifest, rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ruta", type=Path, help="Directorio de una salida Spark COMPLETADO.")
    parser.add_argument("--apply", action="store_true", required=True, help="Autoriza escribir este run.")
    args = parser.parse_args()
    dsn = os.environ.get("SMARTCITY_PG_PUBLISH_DSN")
    if not dsn:
        parser.exit(1, "Configure SMARTCITY_PG_PUBLISH_DSN con un rol de publicación autorizado.\n")
    try:
        import psycopg2

        with closing(psycopg2.connect(
            dsn, connect_timeout=8,
            options="-c timezone=UTC -c statement_timeout=30000 -c lock_timeout=8000",
        )) as conn:
            created = publicar_run(args.ruta, conn)
    except Exception as exc:
        parser.exit(1, f"Publicación fallida ({type(exc).__name__}).\n")
    print("Publicación registrada." if created else "La publicación idéntica ya estaba registrada.")


if __name__ == "__main__":
    main()
