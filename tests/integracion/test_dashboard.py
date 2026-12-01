"""Contratos, métricas, publicaciones y recorrido de la aplicación."""

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from streamlit.testing.v1 import AppTest

from app.adapters import demo, spark
from app.catalog import ENGINES, HIVE, MONGO, PG, QUERIES, SPARK
from app.config import Config
from app.contracts import Filters, State
from app.services import queries
from app.services.overview import METRICS, connected_overview, demo_overview, demo_volume, relative_change, weighted_mean
from app.streamlit_app import initial_filters


class DashboardContractTests(TestCase):
    def test_catalog_has_35_required_queries_plus_s10_and_pg_extensions(self):
        mandatory = (10, 10, 5, 9)
        for engine, prefix, count in zip(ENGINES, "QQHS", mandatory):
            self.assertTrue(all((engine, f"{prefix}{index:02}") in QUERIES for index in range(1, count + 1)))
        self.assertIn((SPARK, "S10"), QUERIES)
        self.assertEqual(len(QUERIES), 40)

    def test_inclusive_ui_day_converts_to_half_open_utc(self):
        day = date(2026, 11, 23)
        filters = Filters.from_dates(day, day)
        self.assertEqual(filters.desde, datetime(2026, 11, 23, tzinfo=timezone.utc))
        self.assertEqual(filters.hasta, datetime(2026, 11, 24, tzinfo=timezone.utc))
        self.assertEqual(Filters(datetime(2026, 11, 22, 18, tzinfo=timezone(timedelta(hours=-6)))).desde,
                         filters.desde)
        with self.assertRaises(ValueError):
            Filters(desde=datetime(2026, 11, 23))
        with self.assertRaises(ValueError):
            Filters.from_dates(date(2026, 11, 25), day)

    def test_demo_indicators_use_one_population_and_have_known_cardinalities(self):
        result = demo_overview(initial_filters("Demo"))
        values = result["values"]
        self.assertEqual(len(METRICS), 25)
        self.assertEqual(values["sensores"], 16)
        self.assertEqual(values["activos"], 12)
        self.assertEqual(values["inactivos"], 4)
        self.assertEqual(values["mediciones"], 1680)
        self.assertEqual(values["dia"], 240)
        self.assertEqual(values["vehiculos"], Decimal("10764"))
        self.assertIsNotNone(values["variacion"])
        self.assertTrue(all(row["naturaleza"] == "sintetico" for row in result["readings"]))
        days = demo_volume(result["readings"], "day")
        hours = demo_volume(result["readings"], "hour")
        self.assertEqual((len(days), len(hours)), (7, 42))
        self.assertEqual(sum(row["cantidad"] for row in hours), 1680)

    def test_filters_change_numeric_population_and_keep_catalog_distinct(self):
        filters = Filters.from_dates(date(2026, 11, 23), date(2026, 11, 23),
                                     zona="Norte", variable="pm25", naturaleza="sintetico")
        result = demo_overview(filters)
        self.assertEqual(result["values"]["mediciones"], 6)
        self.assertEqual(result["values"]["sensores"], 4)
        self.assertIsNone(result["values"]["vehiculos"])
        self.assertAlmostEqual(result["values"]["segundo"], 6 / 86_400)
        uncovered = demo_overview(Filters(naturaleza="real"))
        self.assertIsNone(uncovered["values"]["mediciones"])
        self.assertEqual(uncovered["map"], [])

    def test_weighted_means_and_undefined_relative_change(self):
        self.assertEqual(weighted_mean([{"suma": Decimal("30.00"), "cantidad": 10},
                                        {"suma": Decimal("6.00"), "cantidad": 1}]), Decimal(36) / 11)
        self.assertIsNone(weighted_mean([]))
        self.assertIsNone(relative_change(4, 0))
        self.assertEqual(relative_change(6, 4), 50)

    def test_connected_does_not_mix_sources_for_pm25(self):
        totals = [{"variable": "pm25", "unidad": "µg/m³", "fuente": source, "naturaleza": "real",
                   "suma": Decimal(9), "cantidad": 3} for source in ("LC", "25C")]
        values = connected_overview({
            "totals": totals, "catalog": {}, "observations": {"mediciones": 6, "desde_observado": None,
                                                              "hasta_observado": None},
        }, Filters(naturaleza="real"))["values"]
        self.assertNotIn("pm25", values)
        self.assertEqual(values["mediciones"], 6)

    def test_demo_state_never_falls_back_when_connected_fails(self):
        config = Config()
        filters = initial_filters("Demo")
        spec = QUERIES[PG, "Q01"]
        disconnected = queries.run(spec, filters, {}, config, "Conectado")
        simulated = queries.run(spec, filters, {}, config, "Demo")
        self.assertEqual(disconnected.state, State.PENDING)
        self.assertEqual(disconnected.rows, [])
        self.assertEqual(simulated.state, State.OK)
        self.assertEqual(sum(row["cantidad_sensores"] for row in simulated.rows), 16)
        self.assertIn("desde", simulated.metadata["filtros_no_aplicables"])
        self.assertEqual(queries.run(QUERIES[HIVE, "H01"], filters, {}, config, "Demo").state, State.PENDING)

    def test_publication_matches_utc_and_marks_different_population_historical(self):
        default = initial_filters("Demo")
        manifest = {"filtros": {"desde": "2026-11-23T00:00:00Z",
                                 "hasta": "2026-11-30T00:00:00+00:00", "sintetico": True},
                    "parametros": {"granularidad": "dia"}}
        self.assertTrue(spark._matches(default, {"granularidad": "dia", "limit": 20}, manifest))
        self.assertFalse(spark._matches(default, {"granularidad": "mes"}, manifest))
        self.assertFalse(spark._matches(initial_filters("Conectado"), {}, manifest))

    def test_demo_mongo_q09_groups_each_zone_and_pg_q06_reports_nulls_separately(self):
        filters = Filters.from_dates(demo.DEFAULT_START, demo.DEFAULT_START, variable="pm25")
        query = queries.run(QUERIES[MONGO, "Q09"], filters, {"unidad": "µg/m³"}, Config(), "Demo")
        self.assertEqual({row["zona"]: row["cantidad"] for row in query.rows}, dict.fromkeys(demo.ZONES, 6))
        installs = queries.run(QUERIES[PG, "Q06"], Filters(), {}, Config(), "Demo")
        self.assertEqual(installs.metadata["sin_fecha_instalacion"], 4)
        self.assertTrue(all(row["instalacion"] is not None for row in installs.rows))

    def test_connected_does_not_assign_homogeneity_to_truncated_population(self):
        values = connected_overview({
            "totals": [{"variable": "pm25", "unidad": "µg/m³", "fuente": "LC", "naturaleza": "real",
                        "suma": Decimal(9), "cantidad": 3}],
            "totals_truncated": True, "catalog": {},
            "observations": {"mediciones": 9, "naturalezas": 2, "desde_observado": None, "hasta_observado": None},
        }, Filters())["values"]
        self.assertIsNone(values["mediciones"])
        self.assertNotIn("segundo", values)


class SparkAdapterTests(TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.folder = self.root / "fixture-S03"
        self.lines = self.folder / "jsonl" / "part-00.json"
        self.lines.parent.mkdir(parents=True)
        (self.root / "aprobados.json").write_text('{"S03":"fixture-S03"}', encoding="utf-8")
        self.manifest = {
            "version_contrato": spark.VERSION, "estado": "COMPLETADO", "motor": "Apache Spark",
            "consulta": "S03", "run_id": self.folder.name, "snapshot_id": "fixture-test",
            "fecha_ejecucion_utc": "2026-12-01T04:00:00Z", "cantidad_resultados": 2,
            "formato": ["parquet", "jsonl"], "ruta_resultados": {"parquet": "parquet", "jsonl": "jsonl"},
            "filtros": {"sintetico": True}, "parametros": {"granularidad": "dia"},
            "esquema_salida": {"type": "struct", "fields": [
                {"name": "periodo_inicio", "type": "timestamp"},
                {"name": "valor_promedio", "type": "decimal(22,10)"},
            ]},
        }
        self.config = Config(spark_demo_runs=self.root)
        self.rows = [
            {"periodo_inicio": "2026-11-24T00:00:00.000000Z", "valor_promedio": "8.0000000000"},
            {"periodo_inicio": "2026-11-23T00:00:00.000000Z", "valor_promedio": "7.0100000001"},
        ]

    def read(self):
        (self.folder / "manifiesto.json").write_text(json.dumps(self.manifest), encoding="utf-8")
        self.lines.write_text("\n".join(json.dumps(row) for row in self.rows) + "\n", encoding="utf-8")
        return queries.run(QUERIES[SPARK, "S03"], Filters(naturaleza="sintetico"),
                           {"limit": 1, "granularidad": "dia"}, self.config, "Demo")

    def test_jsonl_fallback_preserves_precision_utc_and_global_order(self):
        result = self.read()
        self.assertEqual(result.state, State.OK)
        self.assertEqual(result.total, 2)
        self.assertEqual(result.metadata["formato"], "JSONL")
        self.assertEqual(result.rows[0]["valor_promedio"], Decimal("7.0100000001"))
        self.assertEqual(result.rows[0]["periodo_inicio"], datetime(2026, 11, 23, tzinfo=timezone.utc))

    def test_fails_closed_for_corrupt_count_or_wrong_decimal_scale(self):
        self.manifest["cantidad_resultados"] = 1
        self.assertEqual(self.read().state, State.ERROR)
        self.manifest["cantidad_resultados"] = 2
        self.rows[1]["valor_promedio"] = "7.01000000011"
        self.assertEqual(self.read().state, State.ERROR)


class DashboardUiTests(TestCase):
    def setUp(self):
        self.environment = patch.dict("os.environ", {"SMARTCITY_MODE": "demo"}, clear=True)
        self.environment.start()
        self.addCleanup(self.environment.stop)
        script = Path(__file__).resolve().parents[2] / "app" / "streamlit_app.py"
        self.app = AppTest.from_file(str(script), default_timeout=10).run()

    def test_navigation_and_summary_charts(self):
        self.assertFalse(self.app.exception)
        self.assertGreaterEqual(len(self.app.get("plotly_chart")), 3)
        for page in ("Movilidad", "Ambiente", "Energía", "IoT", "Analítica Spark", "Estado del sistema"):
            navigation = next(item for item in self.app.radio if item.label == "Navegación")
            navigation.set_value(page).run()
            self.assertFalse(self.app.exception, page)
            if page == "IoT":
                next(item for item in self.app.selectbox if item.label == "Agrupación UTC").set_value("minute").run()
                self.assertEqual(len(self.app.get("plotly_chart")), 2)

    def test_query_catalog_requires_explicit_dispatch(self):
        next(item for item in self.app.radio if item.label == "Navegación").set_value("Centro de consultas").run()
        engine = next(item for item in self.app.selectbox if item.label == "Motor")
        self.assertEqual(engine.options, list(ENGINES))
        for name, count in ((PG, 15), (MONGO, 10), (HIVE, 5), (SPARK, 10)):
            next(item for item in self.app.selectbox if item.label == "Motor").set_value(name).run()
            query = next(item for item in self.app.selectbox if item.label == "Consulta")
            self.assertEqual(len(query.options), count)
            self.assertFalse(self.app.exception)
        next(item for item in self.app.selectbox if item.label == "Motor").set_value(PG).run()
        self.assertFalse(self.app.dataframe)
        next(item for item in self.app.button if item.label == "Ejecutar consulta").click().run()
        self.assertTrue(self.app.dataframe)
        self.assertFalse(self.app.exception)
