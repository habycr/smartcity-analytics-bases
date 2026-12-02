"""Punto de entrada de Streamlit. Ejecutar como módulo Streamlit desde la raíz."""

from datetime import datetime, timezone

import streamlit as st

from app.adapters import curated, demo, postgres, spark, spark_live
from app.catalog import ENGINES, MONGO, QUERIES, SPARK
from app.config import Config
from app.contracts import Filters, NoCoverage, State, Unavailable
from app.services import queries
from app.services.overview import DOMAINS, LABELS, connected_overview, demo_overview, demo_volume
from app.views import visuals

PAGES = ("Resumen", *DOMAINS, "Centro de consultas", "Analítica Spark", "Estado del sistema")
FILTER_LABELS = {"zona": "Zona", "tipo": "Tipo de dispositivo", "variable": "Variable", "fuente": "Fuente",
                 "naturaleza": "Naturaleza", "desde": "Desde", "hasta": "Hasta"}
PARAM_LABELS = {
    "sensor_id": "Identificador del sensor", "unidad": "Unidad", "categoria": "Categoría",
    "valor_min": "Valor mínimo", "valor_max": "Valor máximo", "umbral": "Umbral estricto",
    "variable_x": "Variable X", "variable_y": "Variable Y", "unidad_x": "Unidad X", "unidad_y": "Unidad Y",
    "tipo_sensor_x": "Tipo de sensor X", "tipo_sensor_y": "Tipo de sensor Y", "min_pares": "Mínimo de pares",
    "granularidad": "Granularidad UTC", "ventana_periodos": "Períodos de la media móvil",
    "umbral_z": "Umbral absoluto Z", "min_observaciones": "Mínimo de observaciones",
    "anio_base": "Año base", "anio_comparacion": "Año de comparación", "perfil": "Perfil anual",
    "min_celdas": "Mínimo de celdas comunes", "perfil_movilidad": "Perfil horario de movilidad",
}
PARAM_DEFAULT = {"min_pares": 3, "ventana_periodos": 3, "umbral_z": 3.0, "min_observaciones": 3,
                 "anio_base": 2025, "anio_comparacion": 2026, "min_celdas": 1, "variable_x": "pm25",
                 "variable_y": "pm10"}


def initial_filters(mode):
    if mode == "Demo":
        return Filters.from_dates(demo.DEFAULT_START, demo.END, naturaleza="sintetico")
    return Filters(naturaleza="real")


@st.cache_data(ttl=900, max_entries=16, show_spinner=False)
def scenario(filters):
    return demo_overview(filters)


def reset_filters(mode):
    version = f"{mode}-version"
    st.session_state[version] = st.session_state.get(version, 0) + 1
    st.session_state[f"{mode}-aplicados"] = initial_filters(mode)


def refresh():
    st.session_state["updated"] = datetime.now(timezone.utc)
    for key in ("overview", "query-run", "health", "spark-summary", "iot-volume"):
        st.session_state.pop(key, None)


def _choices(mode):
    if mode == "Demo":
        return {
            "zona": tuple(demo.ZONES), "tipo": ("Movilidad", "Ambiente", "Energía"),
            "variable": tuple(LABELS), "fuente": (demo.SOURCE,),
        }
    current = st.session_state.get("overview")
    rows = current[1].get("series", []) if current and current[0][0] == mode else []
    return {key: sorted({row[key] for row in rows if row.get(key)}) for key in ("zona", "variable", "fuente")}


def sidebar(config):
    with st.sidebar:
        st.html('<div class="sc-brand">SMARTCITY ANALYTICS</div>')
        page = st.radio("Navegación", PAGES, label_visibility="collapsed")
        st.divider()
        mode = st.segmented_control("Modo de datos", ["Demo", "Conectado"], default=config.mode,
                                    selection_mode="single", key="mode") or config.mode
        applied = st.session_state.setdefault(f"{mode}-aplicados", initial_filters(mode))
        st.subheader("Filtros globales")
        scope = f"{mode}-{st.session_state.get(f'{mode}-version', 0)}"
        with st.form(f"filtros-{scope}"):
            default_start = demo.DEFAULT_START if mode == "Demo" else None
            default_end = demo.END if mode == "Demo" else None
            start = st.date_input("Desde (UTC)", default_start, format="DD/MM/YYYY", key=f"{scope}-inicio")
            end = st.date_input("Hasta (UTC)", default_end, format="DD/MM/YYYY", key=f"{scope}-fin")
            dimensions = {}
            for key, options in _choices(mode).items():
                dimensions[key] = st.selectbox(
                    FILTER_LABELS[key], [None, *options], key=f"{scope}-{key}",
                    accept_new_options=mode == "Conectado",
                    format_func=lambda value, key=key: (
                        "Cualquiera" if value is None else LABELS.get(value, value) if key == "variable" else value
                    ),
                )
            if mode == "Conectado":
                dimensions["tipo"] = st.text_input(FILTER_LABELS["tipo"], key=f"{scope}-tipo").strip() or None
            options = ("sintetico", None, "real", "desconocido") if mode == "Demo" else (
                "real", "desconocido", "sintetico", None)
            dimensions["naturaleza"] = st.selectbox(
                FILTER_LABELS["naturaleza"], options, key=f"{scope}-naturaleza",
                format_func=lambda nature: visuals.SAMPLE.get(nature, "Todas (separadas)"),
            )
            dimensions = {key: value.strip() if isinstance(value, str) else value for key, value in dimensions.items()}
            if st.form_submit_button("Aplicar filtros", type="primary", width="stretch"):
                try:
                    applied = Filters.from_dates(start, end, **dimensions)
                    st.session_state[f"{mode}-aplicados"] = applied
                except (ValueError, OverflowError):
                    st.error("Revisa el período. La fecha inicial debe preceder a la fecha final o coincidir con ella.")
        st.button("Limpiar filtros", on_click=reset_filters, args=(mode,), width="stretch")
        st.button("Actualizar datos", on_click=refresh, width="stretch")
        st.caption("Días inclusivos en la interfaz · límites UTC.")
    return page, mode, applied


def _unavailable(message, engine="PostgreSQL · vw_exportacion_hdfs"):
    return {"engine": engine, "series": [], "totals": [], "values": {},
            "map": [], "hourly": [], "distribution": [], "readings": [], "message": message}


def overview(config, mode, filters):
    if mode == "Demo":
        return scenario(filters)
    key = (mode, filters)
    cached = st.session_state.get("overview")
    if cached and cached[0] == key:
        return cached[1]
    try:
        with st.spinner("Consultando observaciones canónicas…"):
            summary = (curated.overview(config, filters) if config.spark_input and config.spark_input_format == "parquet"
                       else connected_overview(postgres.overview(filters, config), filters))
    except Unavailable as exc:
        return _unavailable(str(exc), curated.ENGINE if config.spark_input and config.spark_input_format == "parquet" else "PostgreSQL · vw_exportacion_hdfs")
    except Exception as exc:
        return _unavailable(f"No se pudo consultar la portada ({type(exc).__name__}). Actualiza para reintentar.", curated.ENGINE if config.spark_input and config.spark_input_format == "parquet" else "PostgreSQL · vw_exportacion_hdfs")
    st.session_state["overview"] = (key, summary)
    return summary


def spark_summary(config, mode, filters):
    key = (mode, filters)
    stored = st.session_state.get("spark-summary")
    if stored and stored[0] == key:
        return stored[1]
    spec = QUERIES[SPARK, "S05"]
    result = queries.run(spec, filters, {"limit": 20, "perfil_movilidad": False}, config, mode)
    if result.state in {State.OK, State.EMPTY, State.HISTORICAL}:
        st.session_state["spark-summary"] = (key, result)
    return result


def chart_variable(summary, filters, within=None):
    available = sorted({row["variable"] for row in summary["series"]
                        if within is None or row["variable"] in within})
    if not available:
        return filters.variable or (within[0] if within else "pm25")
    preferred = filters.variable if filters.variable in available else "pm25" if "pm25" in available else available[0]
    return st.selectbox("Variable del gráfico", available, index=available.index(preferred),
                        format_func=lambda value: LABELS.get(value, value))


def summary_page(config, mode, filters):
    summary = overview(config, mode, filters)
    if summary.get("message"):
        st.warning(summary["message"])
    visuals.headline_metrics(summary)
    st.subheader("Comportamiento por zona")
    variable = chart_variable(summary, filters)
    left, right = st.columns([1.4, 1])
    with left.container(border=True):
        st.markdown("#### Serie temporal")
        visuals.chart_series(summary, variable)
    with right.container(border=True):
        st.markdown("#### Comparación de zonas")
        visuals.chart_zones(summary, variable)
    if summary.get("truncated"):
        st.caption("Los gráficos temporales usan las primeras 3 500 combinaciones de día, zona y variable. Acota el período para ampliar la cobertura visible.")
    left, right = st.columns([1, 1.4])
    with left.container(border=True):
        st.markdown("#### Distribución de lecturas")
        visuals.chart_distribution(summary)
    with right.container(border=True):
        st.markdown("#### Ranking de actividad · Spark S05")
        visuals.chart_spark(spark_summary(config, mode, filters))
    st.subheader("Mapa de observaciones")
    visuals.location_map(summary)
    with st.expander("Indicadores y fórmulas de los cuatro dominios"):
        visuals.metric_table(summary, None, key="resumen-kpis")
    st.subheader("Detalle de la selección")
    visuals.table((summary["readings"] or summary["series"])[:250], "resumen-detalle", export=True)


def domain_page(domain, config, mode, filters):
    summary = overview(config, mode, filters)
    st.subheader(domain)
    if summary.get("message"):
        st.warning(summary["message"])
    visuals.metric_table(summary, domain, key=f"indicadores-{domain}")
    variables = {
        "Movilidad": ("vehiculos", "velocidad", "congestion", "tiempo_viaje"),
        "Ambiente": ("pm25", "pm10", "temperatura", "co2", "humedad"),
        "Energía": ("energia_intervalo",),
    }.get(domain)
    if variables:
        variable = chart_variable(summary, filters, variables)
        left, right = st.columns([1.4, 1])
        with left.container(border=True):
            st.markdown("#### Serie temporal")
            visuals.chart_series(summary, variable)
        with right.container(border=True):
            st.markdown("#### Comparación de zonas")
            visuals.chart_zones(summary, variable)
        if domain in ("Movilidad", "Energía"):
            st.markdown("#### Perfil por hora UTC")
            visuals.hourly_chart(summary, variables[0], domain)
    else:
        st.markdown("#### Volumen de lecturas")
        grain = st.selectbox("Agrupación UTC", ("day", "hour", "minute"),
                             format_func={"day": "Día", "hour": "Hora", "minute": "Minuto"}.get)
        if mode == "Demo":
            visuals.iot_volume(demo_volume(summary["readings"], grain), summary["engine"])
        elif config.spark_input or not summary.get("message"):
            cache_key = (filters, grain)
            stored = st.session_state.get("iot-volume")
            if not stored or stored[0] != cache_key:
                try:
                    provider = curated if config.spark_input and config.spark_input_format == "parquet" else postgres
                    stored = (cache_key, *provider.observation_volume(filters, config, grain))
                    st.session_state["iot-volume"] = stored
                except (NoCoverage, Unavailable) as exc:
                    st.info(str(exc))
                    stored = None
                except Exception as exc:
                    st.warning(f"No se pudo consultar la agrupación IoT ({type(exc).__name__}).")
                    stored = None
            if stored:
                visuals.iot_volume(stored[1], summary["engine"], stored[2])
        st.markdown("#### Distribución de lecturas")
        visuals.chart_distribution(summary)
        st.markdown("#### Mapa de observaciones")
        visuals.location_map(summary)
    if variables:
        rows = [row for row in (summary["readings"] or summary["series"]) if row["variable"] in variables]
        visuals.table(rows[:250], f"detalle-{domain}", export=True)


def _parameter(name, spec, mode):
    label = PARAM_LABELS[name]
    if name == "perfil_movilidad":
        return st.checkbox(label, help="Requiere una variable de movilidad y una publicación aprobada con perfil horario.")
    if name in {"granularidad", "perfil"}:
        options = ("dia", "hora", "mes") if name == "granularidad" else ("mes", "hora")
        return st.selectbox(label, options)
    if name in {"min_pares", "ventana_periodos", "min_observaciones", "anio_base", "anio_comparacion", "min_celdas"}:
        minimum, maximum = (1900, 2200) if name.startswith("anio") else (
            2 if name in {"min_pares", "min_observaciones"} else 1, 1000)
        return st.number_input(label, minimum, maximum, PARAM_DEFAULT[name])
    if name == "umbral_z":
        return st.number_input(label, 0.01, 50.0, PARAM_DEFAULT[name], step=0.1)
    if name == "sensor_id" and mode == "Demo":
        return st.selectbox(label, [None, *(row["sensor"] for row in demo.fixtures()[2])],
                            index=1 if spec.id == "Q01" else 0,
                            format_func=lambda value: value or "Cualquiera")
    return st.text_input(label, value=PARAM_DEFAULT.get(name, "")).strip() or None


def _render_result(result, key):
    prefix = f"{result.mode} · {result.engine} · {result.state} · {result.duration * 1000:.0f} ms"
    (st.warning if result.state == State.HISTORICAL else st.error if result.state == State.ERROR else st.info)(
        prefix + (f" · {result.message}" if result.message else ""))
    for note in ("aviso", "advertencia", "cutoff"):
        if result.metadata.get(note):
            st.caption(result.metadata[note])
    if result.metadata.get("applied_filters") != result.filters and "applied_filters" in result.metadata:
        st.caption("Filtros que aplicó el motor · " + " · ".join(
            f"{FILTER_LABELS.get(name, name)} {value}" for name, value in result.metadata["applied_filters"].items()))
    if result.metadata.get("run_id"):
        meta = result.metadata
        st.caption(f"Run {meta['run_id']} · Snapshot {meta['snapshot_id']} · {meta['formato']} · "
                   f"{meta['fecha_ejecucion_utc']} · {meta['filas_publicadas']} filas publicadas")
        if meta.get("ejecucion"):
            st.caption(meta["ejecucion"])
        synthetic = meta["filtros_publicados"].get("sintetico")
        st.caption("Naturaleza de la publicación · " + (
            "Simulada" if synthetic is True else "Real declarada" if synthetic is False else
            "Consultar desglose de las series o de las ejecuciones de origen."))
        with st.expander("Filtros y parámetros de la publicación"):
            st.json({"filtros": meta["filtros_publicados"], "parametros": meta["parametros_publicados"]})
    if result.total is not None:
        st.caption(f"{result.total:,} filas en el resultado.".replace(",", " "))
    ignored = result.metadata.get("filtros_no_aplicables")
    if ignored:
        st.caption("Fuera del alcance de esta consulta · " + ", ".join(FILTER_LABELS.get(key, key) for key in ignored))
    if "sin_fecha_instalacion" in result.metadata:
        st.caption(f"Sin fecha acreditada · {result.metadata['sin_fecha_instalacion']} sensores")
    if result.rows:
        visuals.table(result.rows, key, export=True)


def query_page(config, mode, filters, advanced=False):
    st.subheader("Analítica Spark" if advanced else "Centro de consultas")
    engine = SPARK if advanced else st.selectbox("Motor", ENGINES)
    specs = [spec for spec in QUERIES.values() if spec.engine == engine]
    ids = {spec.id: spec for spec in specs}
    choice = st.selectbox("Consulta", tuple(ids), format_func=lambda value: f"{value} · {ids[value].title}",
                          key=f"consulta-{engine}-{advanced}")
    spec = ids[choice]
    st.markdown(spec.description)
    if engine == SPARK:
        st.caption("Consulta una ejecución aprobada o calcula otra bajo demanda cuando hay una entrada configurada.")
    applicable = queries.supported(spec, config, mode)
    active = filters.for_fields(applicable).active()
    st.caption("Filtros efectivos solicitados · " + (
        " · ".join(f"{FILTER_LABELS.get(key, key)} {value:%d/%m/%Y}" if isinstance(value, datetime)
                   else f"{FILTER_LABELS.get(key, key)} {visuals.SAMPLE.get(value, value)}" for key, value in active.items())
        if active else "ninguno"))
    if "hasta" in active:
        st.caption("En la consulta, el límite superior UTC es exclusivo.")
    if engine == MONGO and spec.id in {"Q02", "Q09"}:
        st.caption("Selecciona las dos fechas en los filtros globales. Q09 requiere también variable y unidad.")
    form = f"consultar-{mode}-{engine}-{spec.id}-{advanced}"
    with st.form(form):
        params = {}
        if spec.parameters:
            columns = st.columns(2)
            for index, name in enumerate(spec.parameters):
                with columns[index % len(columns)]:
                    params[name] = _parameter(name, spec, mode)
        if engine == SPARK and spec.id == "S07":
            params["solo_anomalias"] = st.checkbox("Mostrar únicamente candidatos a anomalía")
        if engine == SPARK and spec.id in spark.APPROVED_IDS - {"S10"}:
            params["recalcular"] = st.checkbox("Recalcular con Spark", disabled=not spark_live.configured(config, mode))
        size, jump = st.columns(2)
        with size:
            limit = st.selectbox("Filas por página", [25, 50, 100, 250], index=1)
        with jump:
            offset = st.number_input("Desplazamiento de filas", min_value=0, max_value=10_000, value=0, step=limit)
        execute = st.form_submit_button("Ejecutar consulta", type="primary")
    result_key = (mode, spec.key, filters, advanced)
    if execute:
        with st.spinner("Ejecutando consulta…"):
            result = queries.run(spec, filters, params | {"limit": limit, "offset": offset}, config, mode)
        st.session_state["query-run"] = result_key, result
    stored = st.session_state.get("query-run")
    if stored and stored[0] == result_key:
        _render_result(stored[1], form)


def health_page(config, mode):
    st.subheader("Estado del sistema")
    st.caption("La comprobación de conexión y contrato se ejecuta bajo demanda.")
    checks = st.session_state.get("health")
    if st.button("Comprobar motores", type="primary"):
        with st.spinner("Comprobando motores y contratos…"):
            checks = mode, queries.check_health(config, mode)
        st.session_state["health"] = checks
    if checks and checks[0] == mode:
        st.table([{"Motor": engine, "Estado": state, "Detalle": description}
                  for engine, (state, description) in checks[1].items()])
        if any(state in {State.ERROR, State.PENDING} for state, _ in checks[1].values()):
            st.warning("Disponibilidad parcial. Cada motor se consulta de forma independiente.")
    else:
        st.table([{"Motor": engine, "Estado": "Comprobación pendiente"} for engine in ENGINES])
    st.markdown("#### Cobertura y actualización")
    st.write("Los estados del catálogo son independientes de la actividad observada. La fecha de una publicación Spark "
             "identifica la ejecución. El período de las observaciones se consulta en el manifiesto.")


def main():
    st.set_page_config(page_title="SmartCity Analytics", layout="wide")
    st.html(visuals.STYLE)
    try:
        config = Config.load()
    except ValueError as exc:
        st.error(str(exc))
        return
    updated = st.session_state.setdefault("updated", datetime.now(timezone.utc))
    page, mode, filters = sidebar(config)
    visuals.hero(filters, updated, mode)
    if mode == "Demo":
        st.warning("Modo demo · observaciones, alertas y coordenadas simuladas.")
    if page == "Resumen":
        summary_page(config, mode, filters)
    elif page in DOMAINS:
        domain_page(page, config, mode, filters)
    elif page in {"Centro de consultas", "Analítica Spark"}:
        query_page(config, mode, filters, advanced=page == "Analítica Spark")
    else:
        health_page(config, mode)


if __name__ == "__main__":
    main()
