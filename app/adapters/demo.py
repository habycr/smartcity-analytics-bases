"""Escenario determinista y simulado. Nunca se invoca desde el modo conectado."""

from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import lru_cache

from app.catalog import PG
from app.contracts import Unavailable

START = date(2026, 11, 9)
END = date(2026, 11, 29)
DEFAULT_START = date(2026, 11, 23)
SOURCE = "Escenario SmartCity"
ZONES = {
    "Centro": (9.9340, -84.0810),
    "Norte": (9.9780, -84.0850),
    "Oeste": (9.9410, -84.1340),
    "Este": (9.9340, -84.0290),
}
VARIABLES = {
    "vehiculos": ("Movilidad", "vehículos"),
    "velocidad": ("Movilidad", "km/h"),
    "congestion": ("Movilidad", "%"),
    "tiempo_viaje": ("Movilidad", "min"),
    "temperatura": ("Ambiente", "°C"),
    "pm25": ("Ambiente", "µg/m³"),
    "pm10": ("Ambiente", "µg/m³"),
    "co2": ("Ambiente", "ppm"),
    "humedad": ("Ambiente", "%"),
    "energia_intervalo": ("Energía", "kWh"),
}


@lru_cache(maxsize=1)
def fixtures():
    readings, events, sensors = [], [], []
    for z, (zone, (lat, lon)) in enumerate(ZONES.items()):
        zone_id = f"Z{z+1:02d}"
        for t, kind in enumerate(("Movilidad", "Ambiente", "Energía")):
            sensors.append({
                "sensor": f"DEMO-{z+1:02d}-{t+1}", "zona": zone, "tipo": kind,
                "estado": "activo", "lat": lat + t * .004, "lon": lon + t * .002,
                "organismo": ("Observatorio urbano", "Red ambiental")[t == 1],
                "instalacion": 2024 + (z + t) % 3, "nombre": f"{kind} · {zone}",
            })
        sensors.append({
            "sensor": f"DEMO-{z+1:02d}-4", "zona": zone, "tipo": "Ambiente",
            "estado": "inactivo", "lat": lat - .004, "lon": lon - .005,
            "organismo": "Red ambiental", "instalacion": None, "nombre": f"Reserva · {zone}",
        })
        for day in range((END - START).days + 1):
            for hour in (6, 9, 12, 15, 18, 21):
                when = datetime.combine(START + timedelta(days=day), datetime.min.time(),
                                        timezone.utc) + timedelta(hours=hour)
                cycle = (day * 5 + hour + z * 7) % 19
                rush = 16 if hour in (9, 18) else 0
                values = (
                    27 + cycle * 3 + rush * 3 - z * 4, 48 - rush - cycle / 4,
                    22 + cycle + rush * 2 - z * 2, 14 + rush / 2 + cycle / 4,
                    22 + cycle / 4 + z / 2, 8 + cycle / 2 + rush / 5,
                    15 + cycle + rush / 2, 390 + cycle * 7 + z * 8,
                    56 + cycle + z * 2, 18 + cycle / 2 + rush + day / 3 - z,
                )
                for (variable, (kind, unit)), value in zip(VARIABLES.items(), values):
                    sensor = sensors[-4 + ("Movilidad", "Ambiente", "Energía").index(kind)]
                    readings.append({
                        "lectura_id": f"{zone_id}-{day}-{hour}-{variable}",
                        "sensor": sensor["sensor"], "zona": zone, "tipo": kind,
                        "variable": variable, "unidad": unit, "fecha": when,
                        "valor": Decimal(str(round(value, 3))), "fuente": SOURCE,
                        "naturaleza": "sintetico",
                    })
                if hour == 18 and cycle % 4 == 0:
                    events.append({
                        "evento_id": f"E-{zone_id}-{day}", "fecha": when, "zona": zone,
                        "sensor": sensors[-3]["sensor"], "fuente": SOURCE,
                        "naturaleza": "sintetico", "variable": "pm25", "unidad": "µg/m³",
                        "categoria": "Ambiental", "tipo": "Ambiente",
                        "severidad": "critica" if cycle > 12 else "alta",
                    })
                if hour == 9 and cycle % 5 == 0:
                    events.append({
                        "evento_id": f"M-{zone_id}-{day}", "fecha": when, "zona": zone,
                        "sensor": sensors[-4]["sensor"], "fuente": SOURCE,
                        "naturaleza": "sintetico", "variable": "vehiculos", "unidad": "vehículos",
                        "categoria": "Movilidad", "tipo": "Movilidad",
                        "severidad": "critica" if cycle > 12 else "alta",
                    })
    return tuple(readings), tuple(events), tuple(sensors)


def _matches(row, filters):
    return all(row.get(key) == value for key, value in filters.active().items()
               if key not in ("desde", "hasta")) and (
        filters.desde is None or row["fecha"] >= filters.desde
    ) and (filters.hasta is None or row["fecha"] < filters.hasta)


def select(filters):
    readings, events, sensors = fixtures()
    selected = filters.for_fields({"zona", "tipo"})
    catalog = [row for row in sensors if all(row[key] == value for key, value in selected.active().items())]
    if filters.naturaleza not in (None, "sintetico") or filters.fuente not in (None, SOURCE):
        catalog = []
    return ([row for row in readings if _matches(row, filters)],
            [row for row in events if _matches(row, filters)], catalog)


def _groups(readings, fields):
    groups = defaultdict(list)
    for row in readings:
        groups[tuple(row[field] for field in fields)].append(row["valor"])
    for key, values in sorted(groups.items()):
        yield dict(zip(fields, key)) | {
            "cantidad": len(values), "maximo": max(values), "minimo": min(values),
            "promedio": sum(values) / len(values),
        }


def execute(spec, filters, params):
    readings, events, sensors = select(filters)
    if spec.engine == PG:
        answer = _pg(spec.id, readings, sensors)
    else:
        answer = _mongo(spec.id, readings, events, filters, params)
    start = params["offset"]
    metadata = {"total": len(answer), "fuente": SOURCE}
    if spec.engine == PG and spec.id == "Q06":
        metadata["sin_fecha_instalacion"] = sum(sensor["instalacion"] is None for sensor in sensors)
    return answer[start:start + params["limit"]], metadata


def _pg(query, readings, sensors):
    if query in {"Q02", "Q05", "Q08", "Q09", "C03"}:
        counts = Counter(s["zona"] for s in sensors)
        rows = [{"zona": zone, "cantidad_sensores": count,
                 "sensores_inactivos": sum(s["estado"] == "inactivo" for s in sensors if s["zona"] == zone)}
                for zone, count in sorted(counts.items(), key=lambda group: (-group[1], group[0]))]
        if query == "Q09":
            return [row for row in rows if row["sensores_inactivos"]]
        if query == "C03":
            return [row for row in rows if row["cantidad_sensores"] * len(rows) > len(sensors)]
        return rows
    if query in {"Q01", "Q03", "Q04", "Q06", "C02"}:
        field = {"Q01": "tipo", "Q03": "estado", "Q04": "organismo", "Q06": "instalacion", "C02": "tipo"}[query]
        counts = Counter(s[field] for s in sensors if (query != "C02" or s["estado"] == "activo")
                         and (query != "Q06" or s["instalacion"] is not None))
        return [{field: label, "cantidad_sensores": count}
                for label, count in sorted(counts.items(), key=lambda group: (group[0] is None, group[0]))]
    if query == "Q07":
        reported = {row["sensor"] for row in fixtures()[0]}
        return [sensor for sensor in sensors if sensor["sensor"] not in reported]
    if query == "Q10":
        counts = Counter(row["sensor"] for row in readings)
        return sorted([{"sensor": s["sensor"], "cantidad_mediciones": counts[s["sensor"]]} for s in sensors],
                      key=lambda row: (-row["cantidad_mediciones"], row["sensor"]))[:20]
    if query == "C01":
        counts = Counter(s["estado"] for s in sensors)
        return [{"activos": counts["activo"], "inactivos": counts["inactivo"]}]
    if query == "C04":
        ordered = sorted(sensors, key=lambda sensor: (sensor["nombre"], sensor["sensor"]))
        return [{"numero": rank, **sensor} for rank, sensor in enumerate(ordered, 1)]
    daily = [dict(row, dia=row["fecha"].date()) for row in readings]
    return list(_groups(daily, ("dia", "zona", "variable", "unidad")))


def _mongo(query, readings, events, filters, params):
    for key, symbol in (("sensor_id", "sensor"), ("unidad", "unidad"), ("categoria", "categoria")):
        if params.get(key):
            readings = [row for row in readings if row.get(symbol) == params[key]]
            events = [row for row in events if row.get(symbol) == params[key]]
    if query == "Q01" and not params.get("sensor_id"):
        raise ValueError("Selecciona un sensor.")
    if query in {"Q02", "Q09"} and (not filters.desde or not filters.hasta):
        raise ValueError("Selecciona las dos fechas.")
    if query == "Q09" and (not filters.variable or not params.get("unidad")):
        raise ValueError("Selecciona variable y unidad.")
    if query in {"Q04", "Q05", "Q08"}:
        if query == "Q04":
            return [row for row in events if row["severidad"] == "critica"]
        key = "zona" if query == "Q05" else "categoria"
        counts = Counter(row[key] for row in events if query != "Q05" or row["categoria"] == "Ambiental")
        return [{key: value, "cantidad": count} for value, count in sorted(counts.items())]
    fields = ("variable", "unidad", "fuente", "naturaleza")
    if query in {"Q03", "Q06", "Q07", "Q09"}:
        if query == "Q09":
            readings = [dict(row, dia=row["fecha"].date()) for row in readings]
        dimension = {"Q03": (), "Q06": ("zona",), "Q07": ("tipo",), "Q09": ("dia", "zona")}[query]
        return list(_groups(readings, dimension + fields))
    if query in {"Q01", "Q02", "Q10"}:
        lower, upper, threshold = (params.get(key) for key in ("valor_min", "valor_max", "umbral"))
        return sorted([row for row in readings if
                       (lower is None or row["valor"] >= Decimal(str(lower))) and
                       (upper is None or row["valor"] <= Decimal(str(upper))) and
                       (threshold is None or row["valor"] > Decimal(str(threshold)))],
                      key=lambda row: (row["fecha"], row["lectura_id"]))
    raise Unavailable("La consulta no tiene un escenario de demostración.")


def spark_fixture_rows():
    """Representación curated del escenario, con una base histórica simulada."""
    for reading in fixtures()[0]:
        for prior in (False, True):
            when = reading["fecha"]
            value = reading["valor"]
            if prior:
                when = when.replace(year=when.year - 1)
                value = (value * Decimal(".9")).quantize(Decimal(".000001"))
            yield {
                "lectura_id": ("BASE-" if prior else "") + reading["lectura_id"],
                "sensor_id": reading["sensor"], "zona_id": reading["zona"],
                "tipo_sensor": reading["tipo"], "variable": reading["variable"],
                "fecha_utc": when.isoformat().replace("+00:00", "Z"),
                "valor": format(value, ".6f"), "unidad": reading["unidad"],
                "fuente": SOURCE, "sintetico": True,
            }


if __name__ == "__main__":
    import json

    for row in spark_fixture_rows():
        print(json.dumps(row, ensure_ascii=False))
