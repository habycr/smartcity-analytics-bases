"""Catálogo de consultas visibles y de sus controles."""

from app.contracts import QuerySpec

PG, MONGO, HIVE, SPARK = "PostgreSQL", "MongoDB", "Hadoop / Hive", "Apache Spark"
ENGINES = (PG, MONGO, HIVE, SPARK)
CATALOG = frozenset({"zona", "tipo"})
READINGS = frozenset({"desde", "hasta", "zona", "variable", "tipo", "fuente", "naturaleza"})
PERIOD_ZONE = frozenset({"desde", "hasta", "zona"})


def _specs(engine, prefix, entries):
    return [
        QuerySpec(engine, f"{prefix}{index:02}", title, description, filters, params)
        for index, (title, description, filters, params) in enumerate(entries, 1)
    ]


def _entry(title, description, filters=CATALOG, *params):
    return title, description, filters, params


pg = _specs(PG, "Q", [
    _entry("Sensores por tipo", "Conteo por tipo de dispositivo en el catálogo."),
    _entry("Sensores por ubicación", "Conteos por ubicación con cobertura del catálogo."),
    _entry("Estado de sensores", "Estados activo e inactivo del catálogo."),
    _entry("Sensores por organismo", "Sensores distintos por organismo responsable."),
    _entry("Ubicaciones con más sensores", "Ranking de ubicaciones con sensores."),
    _entry("Instalaciones por año", "Fechas de instalación acreditadas y conteo separado de fechas ausentes."),
    _entry("Sensores sin actividad", "Sensores que nunca registraron una medición."),
    _entry("Ranking de zonas monitoreadas", "Cobertura del catálogo por zona."),
    _entry("Ubicaciones con sensores inactivos", "Filtra la vista de resumen vigente de PostgreSQL."),
    _entry("Actividad por sensor", "Función almacenada con período semiabierto, hasta 20 sensores.", PERIOD_ZONE),
])
pg += _specs(PG, "C", [
    _entry("Totales por estado", "Conteos del catálogo por estado."),
    _entry("Sensores activos por tipo", "Conteos mediante la CTE de sensores activos."),
    _entry("Zonas sobre el promedio", "Ubicaciones cuyo conteo supera la media."),
    _entry("Sensores por nombre", "Numeración estable mediante ventana."),
    _entry("Estadísticas diarias", "Vista materializada. La operación de refresco es externa.", READINGS),
])
events = READINGS - {"variable", "tipo"}
mongo = _specs(MONGO, "Q", [
    _entry("Lecturas por sensor", "Lecturas de un sensor y fecha de observación.", READINGS, "sensor_id", "unidad"),
    _entry("Lecturas por fechas", "Requiere inicio y fin del período.", READINGS, "sensor_id", "unidad"),
    _entry("Máximos y mínimos", "Extremos por variable, unidad y procedencia.", READINGS, "sensor_id", "unidad"),
    _entry("Eventos críticos", "Eventos de severidad crítica por categoría.", events, "sensor_id", "categoria"),
    _entry("Alertas por zona", "Alertas agrupadas por zona.", READINGS - {"tipo"}, "sensor_id", "unidad"),
    _entry("Promedios por zona", "Media por zona, variable, unidad y procedencia.", READINGS, "sensor_id", "unidad"),
    _entry("Promedios por tipo de sensor", "Media por tipo, variable, unidad y procedencia.", READINGS, "sensor_id", "unidad"),
    _entry("Incidentes por categoría", "Agrupación por categoría con trazabilidad.", events, "sensor_id", "categoria"),
    _entry("Evolución diaria", "Agregación por día UTC. Requiere período, variable y unidad.", READINGS, "sensor_id", "unidad"),
    _entry("Filtros múltiples", "Combina zona, variable, período y rango de valores.", READINGS,
           "sensor_id", "unidad", "valor_min", "valor_max", "umbral"),
])
hive = _specs(HIVE, "H", [
    _entry("Registros por sensor", "Conteo en tablas Hive.", READINGS),
    _entry("Sensor con mayor volumen", "Cantidad de registros o bytes según contrato del equipo.", READINGS),
    _entry("Temperatura histórica", "Procesamiento histórico de temperatura mediante Hive.", READINGS),
    _entry("Eventos por zona", "Conteo de eventos almacenados en HDFS mediante Hive.", events),
    _entry("Comportamiento en un período", "Compara observaciones del período en Hive.", READINGS),
])
spark_base = PERIOD_ZONE | {"naturaleza"}
spark_series = spark_base | {"variable", "tipo"}
spark = _specs(SPARK, "S", [
    _entry("Sensores con más lecturas", "Conteo de filas por sensor.", spark_base),
    _entry("Eventos geográficos", "Eventos únicos por zona y coordenadas disponibles.", spark_base | {"fuente"}),
    _entry("Evolución temporal", "Medias, extremos y conteos por período UTC y serie.", spark_series, "granularidad"),
    _entry("Correlación de variables", "Pearson sobre períodos emparejados. Incluye pares y cobertura.",
           spark_base, "variable_x", "variable_y", "unidad_x", "unidad_y", "tipo_sensor_x",
           "tipo_sensor_y", "granularidad", "min_pares"),
    _entry("Ranking de zonas", "Ranking de actividad por cantidad de lecturas, fuente y naturaleza.",
           READINGS, "perfil_movilidad"),
    _entry("Tendencias", "Media móvil y variación en períodos consecutivos.", spark_series,
           "granularidad", "ventana_periodos"),
    _entry("Anomalías", "Candidatos estadísticos con Z-score y cobertura.", spark_series,
           "umbral_z", "min_observaciones"),
    _entry("Categorías de eventos", "Eventos únicos por categoría, severidad y procedencia.", spark_base | {"fuente"}),
    _entry("Comparación de años", "Compara celdas horarias homólogas y declara su cobertura.",
           spark_series - {"desde", "hasta"}, "anio_base", "anio_comparacion", "perfil", "min_celdas"),
    _entry("Informe consolidado", "Inventario de ejecuciones Spark verificadas del mismo snapshot.", frozenset()),
])
QUERIES = {spec.key: spec for spec in (*pg, *mongo, *hive, *spark)}
