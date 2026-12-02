"""Poblaciones canónicas, agregados y fórmulas de los indicadores."""

from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from app.adapters import demo

DOMAINS = ("Movilidad", "Ambiente", "Energía", "IoT")
CHART_VARIABLES = {name: unit for name, (_, unit) in demo.VARIABLES.items()}
LABELS = {
    "vehiculos": "Vehículos detectados", "velocidad": "Velocidad", "congestion": "Congestión",
    "tiempo_viaje": "Tiempo de viaje", "temperatura": "Temperatura", "pm25": "PM2.5", "pm10": "PM10",
    "co2": "CO₂", "humedad": "Humedad", "energia_intervalo": "Consumo energético",
}


@dataclass(frozen=True)
class Metric:
    key: str
    domain: str
    label: str
    unit: str
    field: str
    method: str

    @property
    def population(self):
        if self.key in {"sensores", "activos", "inactivos"}:
            return "Catálogo de sensores"
        if self.field in {"evento_id", "alerta_id", "incidente_id"}:
            return "Eventos, alertas o incidentes únicos según indicador"
        return "Observaciones canónicas filtradas"

    @property
    def period(self):
        return "Estado de catálogo" if self.population == "Catálogo de sensores" else "Ventana cubierta en UTC"

    @property
    def controls(self):
        if self.population == "Catálogo de sensores":
            return "Zona y tipo de dispositivo"
        return "Período, zona, variable, tipo, fuente y naturaleza"

    @property
    def denominator(self):
        if self.key in {"velocidad", "congestion", "tiempo_viaje", "temperatura", "pm25", "pm10", "co2", "humedad"}:
            return "Cantidad de observaciones compatibles"
        return {
            "energia_zona": "Zonas observadas", "energia_hora": "Horas observadas",
            "variacion": "Consumo de la ventana anterior",
            "minuto": "Minutos cubiertos", "hora": "Horas cubiertas",
            "dia": "Días cubiertos", "segundo": "Segundos cubiertos",
        }.get(self.key, "No aplica")


METRICS = (
    Metric("vehiculos", "Movilidad", "Vehículos detectados", "vehículos", "vehiculos", "Suma de conteos por intervalos no solapados. Puede contar el mismo vehículo en otros intervalos."),
    Metric("velocidad", "Movilidad", "Velocidad promedio", "km/h", "velocidad", "Media ponderada por la cantidad de observaciones válidas."),
    Metric("congestion", "Movilidad", "Congestión promedio", "%", "congestion", "Media de observaciones del indicador porcentual simulado."),
    Metric("incidentes", "Movilidad", "Accidentes e incidentes", "incidentes", "incidente_id", "Incidentes de movilidad únicos en curated; en demo, eventos de movilidad."),
    Metric("tiempo_viaje", "Movilidad", "Tiempo medio de recorrido", "min", "tiempo_viaje", "Media de las duraciones válidas de viajes."),
    Metric("temperatura", "Ambiente", "Temperatura promedio", "°C", "temperatura", "Media de observaciones compatibles ponderada por conteo."),
    Metric("pm25", "Ambiente", "PM2.5 promedio", "µg/m³", "pm25", "Suma de valores entre lecturas de una única fuente y unidad compatibles."),
    Metric("pm10", "Ambiente", "PM10 promedio", "µg/m³", "pm10", "Suma de valores entre lecturas de una única fuente y unidad compatibles."),
    Metric("co2", "Ambiente", "CO₂ promedio", "ppm", "co2", "Media de las lecturas de CO₂ en ppm."),
    Metric("humedad", "Ambiente", "Humedad promedio", "%", "humedad", "Media de las lecturas de humedad relativa."),
    Metric("ambientales", "Ambiente", "Alertas ambientales", "alertas", "alerta_id", "Alertas de variables ambientales en curated; en demo, eventos ambientales académicos."),
    Metric("energia_intervalo", "Energía", "Consumo total", "kWh", "energia_intervalo", "Suma de energía incremental en intervalos no solapados."),
    Metric("energia_zona", "Energía", "Consumo promedio por zona", "kWh", "energia_intervalo", "Consumo total entre zonas con observaciones."),
    Metric("energia_hora", "Energía", "Consumo por hora observada", "kWh", "energia_intervalo", "Consumo total entre horas UTC distintas con observaciones. El perfil muestra la suma por hora del día."),
    Metric("pico", "Energía", "Pico de consumo por intervalo", "kWh", "energia_intervalo", "Mayor energía medida en un intervalo. Unidad de energía por intervalo."),
    Metric("variacion", "Energía", "Variación vs. período anterior", "%", "energia_intervalo", "(Total actual menos anterior) entre total anterior, por 100. Ventanas completas, comparables y de igual duración."),
    Metric("sensores", "IoT", "Sensores del catálogo", "sensores", "sensor_id", "Sensores distintos por zona y tipo. La fecha y variable de lectura no aplican al catálogo."),
    Metric("mediciones", "IoT", "Mediciones recibidas", "lecturas", "lectura_id", "Filas de una sola población canónica de observaciones."),
    Metric("activos", "IoT", "Sensores activos", "sensores", "estado", "Estado activo del catálogo, independiente de la actividad en una ventana."),
    Metric("inactivos", "IoT", "Sensores inactivos", "sensores", "estado", "Estado inactivo del catálogo."),
    Metric("alertas", "IoT", "Alertas generadas", "alertas", "alerta_id", "Identificadores únicos de alertas en una sola población."),
    Metric("minuto", "IoT", "Lecturas por minuto", "lecturas/min", "lectura_id", "Mediciones divididas entre los minutos de la ventana cubierta."),
    Metric("hora", "IoT", "Lecturas por hora", "lecturas/h", "lectura_id", "Mediciones divididas entre las horas de la ventana cubierta."),
    Metric("dia", "IoT", "Lecturas por día", "lecturas/día", "lectura_id", "Mediciones divididas entre los días de la ventana cubierta."),
    Metric("segundo", "IoT", "Lecturas por segundo", "lecturas/s", "lectura_id", "Tasa histórica de observaciones dividida entre los segundos de la ventana cubierta."),
)


def relative_change(current, previous):
    return (current - previous) * 100 / previous if previous not in (None, 0) and current is not None else None


def _groups(rows, fields):
    groups = {}
    for row in rows:
        key = tuple(row[field] for field in fields)
        if key not in groups:
            groups[key] = dict(zip(fields, key)) | {"suma": Decimal(0), "cantidad": 0, "maximo": row["valor"]}
        group = groups[key]
        group["suma"] += row["valor"]
        group["cantidad"] += 1
        group["maximo"] = max(group["maximo"], row["valor"])
    return list(groups.values())


def weighted_mean(rows):
    count = sum(row["cantidad"] for row in rows)
    return sum(row["suma"] for row in rows) / count if count else None


def _rates(count, seconds):
    if count is None or not seconds:
        return {}
    return {key: count * duration / seconds for key, duration in
            (("segundo", 1), ("minuto", 60), ("hora", 3600), ("dia", 86_400))}


def _overlap(filters):
    initial = datetime.combine(demo.START, datetime.min.time(), timezone.utc)
    final = datetime.combine(demo.END + timedelta(days=1), datetime.min.time(), timezone.utc)
    start, end = max(initial, filters.desde or initial), min(final, filters.hasta or final)
    return (start, end) if start < end else (None, None)


def demo_overview(filters):
    readings, events, catalog = demo.select(filters)
    start, end = _overlap(filters)
    covered = bool(start and end and readings)
    by_date = [dict(row, periodo=row["fecha"].replace(hour=0)) for row in readings]
    fields = ("zona", "variable", "unidad", "fuente", "naturaleza")
    daily = _groups(by_date, ("periodo",) + fields)
    totals = _groups(readings, fields[1:])
    by_variable = {row["variable"]: row for row in totals}
    catalog_counts = Counter(s["estado"] for s in catalog)
    active_counts = Counter(row["sensor"] for row in readings)
    points = [dict(zona=s["zona"], latitud=s["lat"], longitud=s["lon"], cantidad=active_counts[s["sensor"]],
                   fuente=demo.SOURCE, naturaleza="sintetico", sensor=s["sensor"]) for s in catalog
              if s["sensor"] in active_counts]
    energy = [row for row in readings if row["variable"] == "energia_intervalo"]
    energy_sum = by_variable.get("energia_intervalo", {}).get("suma")
    zones = {row["zona"] for row in energy}
    energy_hours = {row["fecha"] for row in energy}
    previous_sum = None
    if energy and filters.desde == start and filters.hasta == end:
        previous_start = start - (end - start)
        if previous_start.date() >= demo.START:
            prior, _, _ = demo.select(replace(filters, desde=previous_start, hasta=start))
            prior_energy = [row for row in prior if row["variable"] == "energia_intervalo"]
            previous_sum = sum((row["valor"] for row in prior_energy), Decimal(0)) if prior_energy else None
    environmental_event_count = len({row["evento_id"] for row in events if row["categoria"] == "Ambiental"})
    mobility_event_count = len({row["evento_id"] for row in events if row["categoria"] == "Movilidad"})
    values = {
        key: row["suma"] / row["cantidad"] for key, row in by_variable.items()
        if key not in {"vehiculos", "energia_intervalo"}
    } | {
        "vehiculos": by_variable.get("vehiculos", {}).get("suma"),
        "incidentes": mobility_event_count if by_variable.keys() & {"vehiculos", "velocidad", "congestion", "tiempo_viaje"} else None,
        "ambientales": environmental_event_count if by_variable.keys() & {"temperatura", "pm25", "pm10", "co2", "humedad"} else None,
        "energia_intervalo": energy_sum, "energia_zona": energy_sum / len(zones) if zones else None,
        "energia_hora": energy_sum / len(energy_hours) if energy_hours else None,
        "pico": by_variable.get("energia_intervalo", {}).get("maximo"),
        "variacion": relative_change(energy_sum, previous_sum),
        "sensores": len(catalog) if catalog else None,
        "mediciones": len(readings) if covered else None,
        "activos": catalog_counts["activo"] if catalog else None,
        "inactivos": catalog_counts["inactivo"] if catalog else None,
        "alertas": environmental_event_count if covered else None,
    } | _rates(len(readings), (end - start).total_seconds() if covered else None)
    hourly = [dict(row, hora_utc=row["fecha"].hour) for row in readings
              if row["variable"] in {"vehiculos", "energia_intervalo"}]
    return {
        "series": daily, "totals": totals, "map": points, "values": values, "readings": readings,
        "hourly": _groups(hourly, ("hora_utc",) + fields), "engine": "Demo · Escenario SmartCity",
        "periodo": (start, end), "canonical": True,
        "distribution": [{"tipo": key, "cantidad": value} for key, value in sorted(
            Counter(row["tipo"] for row in readings).items())],
    }


def connected_overview(payload, filters):
    """Publica indicadores corroborados por el contrato, con cobertura visible."""
    totals = payload["totals"]
    confirmed = ("pm25", "pm10")
    values = {}
    origin = {}
    engine = "PostgreSQL · vw_exportacion_hdfs"
    if not payload.get("totals_truncated"):
        for variable in confirmed:
            available = [row for row in totals if row["variable"] == variable and
                         row["unidad"] == CHART_VARIABLES[variable]]
            if len(available) == 1:
                values[variable] = weighted_mean(available)
                row = available[0]
                condition = {"pm25": "LC", "pm10": "25 °C"}[variable] if row["fuente"] == "EPA AQS hourly 2025" else None
                origin[variable] = " · ".join(part for part in (
                    "PostgreSQL", row["fuente"],
                    {"real": "Real", "sintetico": "Simulado", "desconocido": "Procedencia desconocida"}.get(row["naturaleza"]),
                    condition,
                ) if part)
    catalog, obs = payload["catalog"], payload["observations"]
    begin, end = obs["desde_observado"], obs["hasta_observado"]
    values.update(catalog)
    origin.update({metric: "PostgreSQL · vw_catalogo_sensores" for metric in ("sensores", "activos", "inactivos")})
    variety = {row["naturaleza"] for row in totals}
    natural_count = obs.get("naturalezas", len(variety))
    homogeneous = (natural_count == 1 and (not payload.get("totals_truncated") or filters.naturaleza is not None
                                          or "naturalezas" in obs))
    values["mediciones"] = (obs["mediciones"] or None) if homogeneous else None
    values.update(_rates(values["mediciones"], (end - begin).total_seconds() if begin and end and homogeneous else None))
    coverage_label = {"real": "Real", "sintetico": "Simulado", "desconocido": "Procedencia desconocida"}.get(filters.naturaleza)
    origin.update({metric: f"{engine} · {coverage_label}" for metric in ("mediciones", "minuto", "hora", "dia", "segundo")
                   if coverage_label})
    return payload | {
        "values": values, "engine": engine, "provenance": origin,
        "periodo": (begin, end), "canonical": True,
        "distribution": payload.get("distribution", []),
        "hourly": [], "readings": [],
    }


def demo_volume(readings, grain):
    counts = Counter()
    for row in readings:
        when = row["fecha"].replace(second=0, microsecond=0)
        if grain == "day":
            when = when.replace(hour=0, minute=0)
        elif grain == "hour":
            when = when.replace(minute=0)
        key = (when, row["fuente"], row["naturaleza"])
        counts[key] += 1
    return [{"periodo": when, "fuente": source, "naturaleza": nature, "cantidad": count}
            for (when, source, nature), count in sorted(counts.items())]
