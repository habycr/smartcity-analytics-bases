"""Componentes de presentación del dashboard."""

from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from html import escape
import csv
import io
import json
import math
from urllib.parse import quote

import pandas as pd
import plotly.graph_objects as go
import pydeck as pdk
import streamlit as st

from app.services.overview import CHART_VARIABLES, LABELS, METRICS, weighted_mean

PALETTE = ("#53dfce", "#73a6ff", "#efb363", "#b898fd", "#fa91a5", "#70c39b")
SAMPLE = {"real": "Real", "sintetico": "Simulado", "desconocido": "Procedencia desconocida"}
OFFLINE_MAP_STYLE = "data:application/json," + quote(json.dumps({
    "version": 8, "sources": {},
    "layers": [{"id": "fondo", "type": "background", "paint": {"background-color": "#101d2d"}}],
}))

STYLE = """
<style>
.sc-hero {
  border: 1px solid #24384e;
  border-radius: 17px;
  background: radial-gradient(ellipse at 96% 10%, #15394a 0%, transparent 57%), #111e30;
  padding: clamp(1.05rem, 2.45vw, 2.1rem);
  margin-bottom: .35rem;
}
.sc-hero h1 {font-size: clamp(2rem, 3.15vw, 3.2rem); letter-spacing: -.045em; margin: .12rem 0 .45rem; padding: 0;}
.sc-hero p {margin: 0; color: #bdcddd;}
.sc-hero .sc-overline, .sc-brand {color: #64e5d4; font-size: .79rem; letter-spacing: .12em; font-weight: 700;}
.sc-meta {display:flex; flex-wrap: wrap; column-gap: 1.25rem; row-gap: .35rem; margin-top: 1rem; font-size: .86rem; color: #b7ccdf;}
.sc-meta strong {color: #e6f2f9;}
.sc-kpi {
  border: 1px solid #24384e; border-radius: 12px; background: #101e2e;
  padding: .95rem 1.1rem; min-height: 155px; overflow-wrap: anywhere;
}
.sc-kpi p {margin: 0;}
.sc-kpi-domain {font-size: .78rem; font-weight: 700; letter-spacing: .025em;}
.sc-kpi-number {font-size: clamp(1.65rem, 2.7vw, 2.42rem); font-weight: 720; letter-spacing: -.038em; line-height: 1.2;}
.sc-kpi-unit {color: #b9c9d9; font-size: .82rem; font-weight: 500;}
.sc-kpi-name {color: #eef3f9; font-size: .93rem; margin-top: .15rem !important;}
.sc-kpi-origin {color: #a8bdd0; font-size: .78rem; margin-top: .35rem !important;}
</style>
"""


def display(value):
    if value is None:
        return "N/D"
    if isinstance(value, int):
        return f"{value:,}".replace(",", " ")
    if isinstance(value, (float, Decimal)):
        if value == int(value):
            return display(int(value))
        digits = 4 if abs(value) < .1 else 1
        return f"{value:,.{digits}f}".replace(",", " ").replace(".", ",").rstrip("0").rstrip(",")
    return str(value)


def hero(filters, updated, mode):
    start = filters.desde.strftime("%d/%m/%Y") if filters.desde else "Sin inicio"
    if filters.hasta:
        end = (filters.hasta - timedelta(days=1)).strftime("%d/%m/%Y")
    else:
        end = "Sin fin"
    st.html(f"""
<section class="sc-hero">
  <div class="sc-overline">SMARTCITY ANALYTICS</div>
  <h1>Inteligencia urbana</h1>
  <p>Consulta y compara el comportamiento de la ciudad en cuatro dominios.</p>
  <div class="sc-meta">
    <span><strong>Período UTC</strong> · {escape(start)} — {escape(end)}</span>
    <span><strong>Actualización UTC</strong> · {updated:%d/%m/%Y %H:%M:%S}</span>
    <span><strong>Modo</strong> · {escape(mode)}</span>
  </div>
</section>
""")


def headline_metrics(summary):
    keys = ("vehiculos", "pm25", "energia_intervalo", "sensores")
    metrics = {metric.key: metric for metric in METRICS}
    for column, key, color in zip(st.columns(4), keys, PALETTE):
        metric = metrics[key]
        number = summary["values"].get(key)
        origin = _origin(summary, key) if number is not None else "Sin cobertura"
        title = escape(metric.domain)
        with column:
            st.html(f"""
<div class="sc-kpi">
  <p class="sc-kpi-domain" style="color:{color}">{title}</p>
  <p class="sc-kpi-number">{escape(display(number))} <span class="sc-kpi-unit">{escape(metric.unit) if number is not None else ""}</span></p>
  <p class="sc-kpi-name">{escape(metric.label)}</p>
  <p class="sc-kpi-origin">{escape(origin)}</p>
</div>
""")


def metric_table(summary, domain, *, key):
    columns = {"Indicador": [], "Valor": [], "Unidad": [], "Campo": [], "Cálculo": [], "Estado": [],
               "Origen": [], "Población": [], "Período": [], "Denominador": [], "Filtros": []}
    for metric in METRICS:
        if domain and metric.domain != domain:
            continue
        value = summary["values"].get(metric.key)
        for field, item in zip(columns, (f"{metric.domain} · {metric.label}" if domain is None else metric.label,
                                        display(value), metric.unit, metric.field, metric.method,
                                        "Disponible" if value is not None else "Sin cobertura", _origin(summary, metric.key),
                                        metric.population, metric.period, metric.denominator, metric.controls)):
            columns[field].append(item)
    st.dataframe(pd.DataFrame(columns), hide_index=True, width="stretch", key=key)


def _origin(summary, key):
    return summary.get("provenance", {}).get(key, summary["engine"])


def _layout(figure, *, height=308, ylabel=None, legend=False):
    figure.update_layout(
        height=height, showlegend=legend, plot_bgcolor="#101d2d", paper_bgcolor="#101d2d",
        font={"family": "Arial, sans-serif", "color": "#cfdeeb", "size": 12},
        margin={"l": 42, "r": 20, "t": 18, "b": 38}, hoverlabel={"bgcolor": "#1e3850"},
        legend={"orientation": "h", "y": -0.18}, yaxis_title=ylabel,
        xaxis={"gridcolor": "#24374b"}, yaxis={"gridcolor": "#24374b", "zerolinecolor": "#30465c"},
    )
    st.plotly_chart(figure, theme=None, config={"displaylogo": False, "responsive": True}, width="stretch")


def chart_series(summary, variable):
    unit = CHART_VARIABLES.get(variable)
    rows = [row for row in summary["series"] if row["variable"] == variable and (not unit or row["unidad"] == unit)]
    if not rows:
        st.info("Sin observaciones para mostrar en la serie.")
        return
    groups = defaultdict(list)
    for row in rows:
        groups[(row["zona"], row["unidad"], row["fuente"], row["naturaleza"])].append(row)
    figure = go.Figure()
    provenance = {(key[1], key[2], key[3]) for key in groups}
    for index, ((zone, uom, source, nature), group) in enumerate(sorted(groups.items())):
        ordered = sorted(group, key=lambda row: row["periodo"])
        value = [row["suma"] if variable in ("energia_intervalo", "vehiculos") else row["suma"] / row["cantidad"]
                 for row in ordered]
        figure.add_trace(go.Scatter(
            name=zone if len(provenance) == 1 else f"{zone} · {source} · {SAMPLE.get(nature, nature)} · {uom}",
            x=[row["periodo"] for row in ordered], y=[float(item) for item in value],
            customdata=[row["cantidad"] for row in ordered], mode="lines+markers",
            marker={"color": PALETTE[index % len(PALETTE)], "size": 5}, line={"width": 2},
            hovertemplate=f"%{{x|%d %b}} · %{{y:.2f}} {uom}<br>%{{customdata}} lecturas",
        ))
    figure.update_xaxes(tickformat="%d/%m")
    _layout(figure, ylabel=unit, legend=True)
    st.caption(summary["engine"] + " · UTC · " + ", ".join(
        f"{source} ({SAMPLE.get(nature, nature)})" for source, nature in sorted({(k[2], k[3]) for k in groups})))


def chart_zones(summary, variable):
    unit = CHART_VARIABLES.get(variable)
    rows = [row for row in summary["series"] if row["variable"] == variable and (not unit or row["unidad"] == unit)]
    if not rows:
        st.info("Sin observaciones para comparar zonas.")
        return
    groups = defaultdict(lambda: defaultdict(list))
    for row in rows:
        groups[(row["unidad"], row["fuente"], row["naturaleza"])][row["zona"]].append(row)
    figure = go.Figure()
    for index, ((uom, source, nature), zones) in enumerate(sorted(groups.items())):
        values = [(zone, sum(row["suma"] for row in series)
                   if variable in ("energia_intervalo", "vehiculos") else weighted_mean(series))
                  for zone, series in zones.items()]
        ranked = sorted(values, key=lambda pair: (-pair[1], pair[0]))[:20]
        figure.add_bar(x=[row[0] for row in ranked], y=[float(row[1]) for row in ranked],
                       name=f"{source} · {SAMPLE.get(nature, nature)}",
                       marker_color=PALETTE[index % len(PALETTE)], hovertemplate=f"%{{x}} · %{{y:.2f}} {uom}")
    _layout(figure, ylabel=unit, legend=len(groups) > 1)
    st.caption(summary["engine"] + " · " + ", ".join(
        f"{source} ({SAMPLE.get(nature, nature)})" for source, nature in sorted({(k[1], k[2]) for k in groups})))
    if summary.get("truncated"):
        st.caption("Comparación parcial porque la selección excede el máximo de series diarias.")


def chart_distribution(summary):
    rows = summary["distribution"]
    if not rows:
        st.info("La selección no contiene lecturas con distribución calculable.")
        return
    figure = go.Figure(go.Pie(
        labels=[row["tipo"] if "naturaleza" not in row else
                f"{row['tipo']} · {SAMPLE.get(row['naturaleza'], row['naturaleza'])} · {row['fuente']}"
                for row in rows],
        values=[row["cantidad"] for row in rows], hole=.64,
        marker={"colors": PALETTE}, textinfo="percent",
        hovertemplate="%{label} · %{value} lecturas (%{percent})",
    ))
    figure.add_annotation(text=f"{display(sum(row['cantidad'] for row in rows))}<br>lecturas",
                          x=.5, y=.5, showarrow=False, font={"size": 15, "color": "#e3eff8"})
    _layout(figure, legend=True)
    st.caption(summary["engine"])
    if summary.get("distribution_truncated"):
        st.caption("Distribución parcial. Acota por fuente o tipo de dispositivo.")


def chart_spark(result):
    if not result.rows:
        st.info(result.message or result.state)
        return
    if "posicion" not in result.columns:
        st.info("La publicación S05 aprobada corresponde al perfil horario. Explórala en Analítica Spark.")
        return
    figure = go.Figure()
    groups = defaultdict(list)
    for row in result.rows:
        groups[(row["fuente"], row["sintetico"])].append(row)
    for index, ((source, synthetic), rows) in enumerate(sorted(groups.items())):
        figure.add_bar(
            x=[row["cantidad_lecturas"] for row in rows], y=[row["zona_id"] for row in rows],
            orientation="h", marker_color=PALETTE[index % len(PALETTE)],
            name=f"{source} · {'Simulado' if synthetic else 'Real declarado'}",
            hovertemplate="%{y} · %{x} lecturas", customdata=[row["posicion"] for row in rows],
        )
    figure.update_yaxes(autorange="reversed")
    figure.update_xaxes(title="Lecturas procesadas", rangemode="tozero")
    _layout(figure, legend=len(groups) > 1)
    origin = ", ".join(f"{source} ({'simulado' if synthetic else 'real declarado'})" for source, synthetic in groups)
    st.caption(f"Apache Spark · S05 · {result.state} · {result.metadata['run_id']} · {origin}")
    if result.message:
        st.warning(result.message)


def location_map(summary):
    points = [row for row in summary["map"] if row.get("latitud") is not None and row.get("longitud") is not None]
    if not points:
        st.info("La selección no tiene coordenadas disponibles.")
        return
    for index, point in enumerate(points):
        points[index] = point | {"latitud": float(point["latitud"]), "longitud": float(point["longitud"]),
                                 "naturaleza": SAMPLE.get(point["naturaleza"], point["naturaleza"])}
    map_kind = st.radio("Capa del mapa", ("Puntos", "Calor"), horizontal=True)
    if map_kind == "Puntos":
        layer = pdk.Layer("ScatterplotLayer", points, get_position="[longitud, latitud]",
                          radius_min_pixels=6, radius_max_pixels=14, get_radius=190,
                          get_fill_color=[74, 217, 198, 215], get_line_color=[187, 255, 244, 225],
                          stroked=True, line_width_min_pixels=1, pickable=True)
    else:
        layer = pdk.Layer("HeatmapLayer", points, get_position="[longitud, latitud]",
                          get_weight="cantidad", radius_pixels=42)
    west, east = min(row["longitud"] for row in points), max(row["longitud"] for row in points)
    south, north = min(row["latitud"] for row in points), max(row["latitud"] for row in points)
    span = max((east - west) / 1.6, north - south, .075)
    zoom = max(0, min(12, math.log2(125 / span)))
    view = pdk.ViewState(latitude=(north + south) / 2, longitude=(west + east) / 2, zoom=zoom)
    layers = [layer]
    if span < .25:
        grid = []
        for axis in range(2):
            center = (view.longitude, view.latitude)
            for step in range(-5, 6):
                start, end = list(center), list(center)
                start[axis] += step * .025
                end[axis] = start[axis]
                start[1 - axis] -= .18
                end[1 - axis] += .18
                grid.append({"inicio": start, "fin": end})
        layers.insert(0, pdk.Layer("LineLayer", grid, get_source_position="inicio",
                                   get_target_position="fin", get_color=[43, 66, 87, 185], get_width=1))
        by_zone = defaultdict(list)
        for point in points:
            by_zone[point["zona"]].append(point)
        labels = [{"zona": zone, "punto": [sum(point["longitud"] for point in zone_points) / len(zone_points),
                                           max(point["latitud"] for point in zone_points)]}
                  for zone, zone_points in by_zone.items()]
        layers.append(pdk.Layer("TextLayer", labels, get_position="punto", get_text="zona",
                                get_pixel_offset=[0, -16], get_color=[188, 211, 230, 255],
                                get_size=13, get_text_anchor="'middle'"))
    tooltip = {"text": "{zona}\n{cantidad} lecturas\n{fuente}\n{naturaleza}"}
    deck = pdk.Deck(layers=layers, initial_view_state=view, tooltip=tooltip,
                    map_provider=None, map_style=OFFLINE_MAP_STYLE)
    st.pydeck_chart(deck, height=350, width="stretch")
    st.caption(summary["engine"] + " · " + ", ".join(sorted({row["naturaleza"] for row in points})) +
               " · Sin cartografía externa. Los puntos corresponden a coordenadas de las observaciones o sensores.")
    if summary.get("map_truncated"):
        st.caption("El mapa muestra como máximo 1 000 combinaciones de zona y coordenadas.")


def hourly_chart(summary, variable, domain):
    rows = [row for row in summary["hourly"] if row["variable"] == variable]
    if not rows:
        st.info("Sin cobertura para el perfil horario de esta selección.")
        return
    figures = defaultdict(lambda: defaultdict(Decimal))
    for row in rows:
        figures[f'{row["zona"]} · {row["fuente"]} · {row["naturaleza"]}'][row["hora_utc"]] += row["suma"]
    figure = go.Figure()
    for index, (zone, hours) in enumerate(sorted(figures.items())):
        ordered = sorted(hours)
        figure.add_bar(x=ordered, y=[float(hours[hour]) for hour in ordered], name=zone,
                       marker_color=PALETTE[index % len(PALETTE)])
    figure.update_xaxes(title="Hora UTC", dtick=3)
    _layout(figure, ylabel=CHART_VARIABLES[variable], legend=True)
    st.caption(f"{summary['engine']} · {domain} · suma por hora del día en el período")


def iot_volume(rows, origin, truncated=False):
    if not rows:
        st.info("Sin observaciones para esta agrupación.")
        return
    groups = defaultdict(list)
    for row in rows:
        groups[(row["fuente"], row["naturaleza"])].append(row)
    figure = go.Figure()
    for index, ((source, nature), series) in enumerate(sorted(groups.items())):
        points = sorted(series, key=lambda row: row["periodo"])
        figure.add_scatter(x=[row["periodo"] for row in points], y=[row["cantidad"] for row in points],
                           name=f"{source} · {SAMPLE.get(nature, nature)}", mode="lines+markers",
                           marker_color=PALETTE[index % len(PALETTE)], marker_size=5,
                           hovertemplate="%{x|%d/%m %H:%M} UTC · %{y} lecturas")
    _layout(figure, ylabel="Lecturas", legend=True)
    st.caption(f"{origin} · UTC · conteos por intervalo con observaciones")
    if truncated:
        st.caption("Cobertura parcial. Se muestran los 1 000 grupos más recientes.")


def _cell(value):
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat() if value.utcoffset() is not None else value.isoformat()
    return value


def table(rows, key, *, empty="Sin filas para la selección.", export=False):
    if not rows:
        st.info(empty)
        return
    columns = list(rows[0])
    search = st.text_input("Buscar en la tabla", key=f"{key}-search", placeholder="Sensor, zona o valor")
    selected = [row for row in rows if not search or any(
        search.casefold() in str(value).casefold() for value in row.values())]
    if not selected:
        st.info("La búsqueda no encontró coincidencias en esta página.")
        return
    rendered = [{name: _cell(row.get(name)) for name in columns} for row in selected]
    st.dataframe(pd.DataFrame(rendered), hide_index=True, width="stretch", height=min(390, 38 + 35 * len(rendered)),
                 key=f"{key}-table")
    st.caption(f"{len(rendered)} de {len(rows)} filas en esta página.")
    if export:
        data = io.StringIO()
        writer = csv.DictWriter(data, fieldnames=columns)
        writer.writeheader()
        writer.writerows({name: f"'{value}" if isinstance(value, str) and value[:1] in "=+-@\t\r\n" and
                         not isinstance(original.get(name), Decimal) else value for name, value in row.items()}
                         for row, original in zip(rendered, selected))
        st.download_button("Descargar CSV", data.getvalue().encode("utf-8"), f"{key}.csv", "text/csv",
                           key=f"{key}-csv", on_click="ignore")
