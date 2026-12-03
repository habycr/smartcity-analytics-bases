"""Comprueba originales EPA contra el catálogo integrado, sin cargar bases de datos."""
import argparse
import csv
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import io
import json
from pathlib import Path
import zipfile

from postgres.carga import CUT_OFF, sensor_key, site_key

ROOT = Path(__file__).resolve().parents[1]


def csv_catalog(path, key, required):
    with Path(path).open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if not set(required) <= set(reader.fieldnames or []):
            raise ValueError(f"Columnas requeridas ausentes: {path}")
        result = {}
        for row in reader:
            identity = row[key]
            if not identity or identity in result:
                raise ValueError(f"Identificador vacío o duplicado: {path}: {identity}")
            result[identity] = row
    if not result:
        raise ValueError(f"Catálogo vacío: {path}")
    return result


def coordinates(row, latitude, longitude):
    try:
        lat, lon = Decimal(row[latitude]), Decimal(row[longitude])
        if lat.is_finite() and lon.is_finite() and -90 <= lat <= 90 and -180 <= lon <= 180:
            return lat, lon
    except (InvalidOperation, KeyError, TypeError):
        pass
    raise ValueError("Coordenadas ausentes, no finitas o fuera de rango")


def original(path, member, targets, key, required):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    found, duplicates, dates = {}, [], set()
    count = invalid_coordinates = 0
    with zipfile.ZipFile(path) as archive:
        if archive.namelist() != [member] or archive.testzip() is not None:
            raise ValueError(f"ZIP inválido o miembros inesperados: {path}")
        size = archive.getinfo(member).file_size
        with archive.open(member) as raw, io.TextIOWrapper(raw, encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            if not set(required) <= set(reader.fieldnames or []):
                raise ValueError(f"Columnas requeridas ausentes: {member}")
            for row in reader:
                count += 1
                dates.add(row["Extraction Date"])
                try:
                    coordinates(row, "Latitude", "Longitude")
                except ValueError:
                    invalid_coordinates += 1
                identity = key(row)
                if identity in targets:
                    if identity in found:
                        duplicates.append(identity)
                    found[identity] = row
    return found, {
        "archivo": str(path), "bytes": Path(path).stat().st_size, "sha256": digest.hexdigest(),
        "miembro": member, "bytes_csv": size, "filas": count,
        "fechas_extraccion": sorted(dates), "coordenadas_invalidas_poblacion_completa": invalid_coordinates,
        "objetivos": len(targets), "encontrados": len(found),
        "faltantes": sorted(set(targets) - set(found)), "duplicados_objetivo": duplicates,
    }


def audit(data, catalog):
    data, catalog = Path(data), Path(catalog)
    sites = csv_catalog(catalog / "ubicacion.csv", "id_ubicacion",
                        ["id_ubicacion", "nombre_zona", "distrito", "latitud", "longitud"])
    sensors = csv_catalog(catalog / "sensor.csv", "id_sensor",
                          ["id_sensor", "id_ubicacion", "id_organismo", "nombre", "tipo_sensor", "estado", "fecha_instalacion"])
    agencies = csv_catalog(catalog / "organismo_responsable.csv", "id_organismo", ["id_organismo", "nombre"])
    official_sites, sr = original(data / "aqs_sites.zip", "aqs_sites.csv", sites, site_key,
                                 ["State Code", "County Code", "Site Number", "Latitude", "Longitude", "Extraction Date", "Local Site Name", "County Name", "Owning Agency"])
    official_sensors, mr = original(data / "aqs_monitors.zip", "aqs_monitors.csv", sensors, sensor_key,
                                   ["State Code", "County Code", "Site Number", "Parameter Code", "POC", "Parameter Name", "Latitude", "Longitude", "Extraction Date", "Collecting Agency", "Reporting Agency", "Last Sample Date"])
    errors = []
    for label, report in [("sites", sr), ("monitors", mr)]:
        for key in ("faltantes", "duplicados_objetivo"):
            if report[key]:
                errors.append({"catalogo": label, "problema": key, "ids": report[key]})

    def equal(identity, name, actual, expected):
        if actual != expected:
            errors.append({"id": identity, "campo": name, "integrado": str(actual), "original_derivado": str(expected)})

    for identity, row in sites.items():
        if identity not in official_sites:
            continue
        official = official_sites[identity]
        try:
            equal(identity, "coordenadas", coordinates(row, "latitud", "longitud"), coordinates(official, "Latitude", "Longitude"))
        except ValueError as exc:
            errors.append({"id": identity, "problema": str(exc)})
        equal(identity, "nombre_zona", row["nombre_zona"], (official["Local Site Name"].strip() or f"Estación {identity} (nombre generado)")[:150])
        equal(identity, "distrito", row["distrito"], (official["County Name"].strip() or "Condado no indicado")[:120])
    for identity, row in sensors.items():
        if identity not in official_sensors:
            continue
        official = official_sensors[identity]
        zone = site_key(official)
        equal(identity, "id_ubicacion", row["id_ubicacion"], zone)
        if row["id_ubicacion"] not in sites or row["id_organismo"] not in agencies:
            errors.append({"id": identity, "problema": "Referencia de catálogo inexistente"})
            continue
        try:
            equal(identity, "coordenadas_monitor", coordinates(sites[row["id_ubicacion"]], "latitud", "longitud"), coordinates(official, "Latitude", "Longitude"))
        except ValueError as exc:
            errors.append({"id": identity, "problema": str(exc)})
        site = official_sites.get(zone, {})
        agency = (official["Collecting Agency"].strip() or official["Reporting Agency"].strip() or site.get("Owning Agency", "").strip())
        equal(identity, "organismo", agencies[row["id_organismo"]]["nombre"], agency)
        equal(identity, "tipo_sensor", row["tipo_sensor"], "particulas")
        equal(identity, "nombre", row["nombre"], f"Monitor EPA {official['Parameter Name']} {identity}"[:150])
        equal(identity, "fecha_instalacion", row["fecha_instalacion"], "")
        sampled = date.fromisoformat(official["Last Sample Date"]) if official["Last Sample Date"].strip() else None
        equal(identity, "estado", row["estado"], "activo" if sampled is not None and sampled >= CUT_OFF else "inactivo")
    return {"estado": "FAIL" if errors else "PASS", "sites": sr, "monitors": mr, "errores": errors,
            "alcance": "Subconjunto integrado completo, con POC y ceros iniciales; metadatos derivados con reglas del cargador. Los originales completos son poblaciones mayores. No modifica CSV, bases, coordenadas ni IDs.",
            "verificacion_utc": datetime.now(timezone.utc).isoformat()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--datos", type=Path, default=ROOT / "datos/reales")
    parser.add_argument("--catalogo", type=Path, default=ROOT / "postgres/datos_muestra")
    parser.add_argument("--salida", type=Path, required=True)
    args = parser.parse_args()
    if args.salida.exists():
        parser.error("La evidencia debe ser nueva")
    try:
        result = audit(args.datos, args.catalogo)
    except (OSError, ValueError, zipfile.BadZipFile) as exc:
        result = {"estado": "FAIL", "error": str(exc)}
    with args.salida.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)
    print(result["estado"], args.salida)
    return int(result["estado"] != "PASS")


if __name__ == "__main__":
    raise SystemExit(main())
