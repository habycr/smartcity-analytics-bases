"""Contrato SQL y fixture privado, activado con SMARTCITY_TEST_POSTGRES=1."""

import os
import json
import subprocess
import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

from app.adapters import postgres
from app.config import Config
from app.contracts import Filters, NoCoverage, Unavailable
from postgres.publicar_spark import _store, publicar_run

_ROOT = Path(__file__).resolve().parents[2]
_SEED_SOURCE = "DEMO - generado por 02_seed.sql"


class PostgresContractTests(unittest.TestCase):
    def test_catalog_is_complete_and_dates_apply_only_to_q10(self):
        self.assertEqual(
            set(postgres.SUPPORTED_FILTERS),
            {f"Q{i:02}" for i in range(1, 11)} | {f"C{i:02}" for i in range(1, 6)},
        )
        self.assertEqual(
            [query for query, filters in postgres.SUPPORTED_FILTERS.items() if "desde" in filters],
            ["Q10"],
        )

    def test_unconfigured_does_not_use_implicit_service(self):
        with self.assertRaises(Unavailable):
            postgres.health(Config())


@unittest.skipUnless(os.environ.get("SMARTCITY_TEST_POSTGRES") == "1", "Requiere clúster PostgreSQL efímero")
class PostgresLocalTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import psycopg2

        cls.connect = staticmethod(psycopg2.connect)
        cls.pg_error = psycopg2.Error
        cls.process_env = {"PATH": "/usr/bin:/bin", "LC_ALL": "C.UTF-8"}
        cls.binaries = Path(subprocess.check_output(
            ["pg_config", "--bindir"], env=cls.process_env, text=True,
        ).strip())
        cls.temp = tempfile.TemporaryDirectory(prefix="smartcity-pg-test-", dir="/tmp")
        cls.addClassCleanup(cls.temp.cleanup)
        cls.socket = Path(cls.temp.name)
        cls.port = 55439
        cls.data = cls.socket / "data"
        cls.log = cls.socket / "server.log"
        cls._tool("initdb", "-D", cls.data, "--username=dashboard_owner", "--no-locale",
                  "--encoding=UTF8", "--auth-local=trust", "--auth-host=reject")
        cls._tool("pg_ctl", "-D", cls.data, "-l", cls.log, "-o",
                  f"-c listen_addresses='' -c unix_socket_directories={cls.socket} -p {cls.port}", "-w", "start")
        cls.addClassCleanup(cls._tool, "pg_ctl", "-D", cls.data, "-w", "-m", "fast", "stop")
        for name in ("01_schema.sql", "02_seed.sql", "04_vistas.sql", "05_vistas_materializadas.sql",
                     "publicacion_spark/01_esquema.sql"):
            cls._tool("psql", "-X", "-h", cls.socket, "-p", cls.port, "-U", "dashboard_owner",
                      "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-f", _ROOT / "postgres" / name)
        with closing(cls.connect(cls._dsn("dashboard_owner"))) as owner:
            with owner, owner.cursor() as cursor:
                cursor.execute("""
                    REFRESH MATERIALIZED VIEW public.mv_resumen_mediciones_diarias;
                    CREATE ROLE dashboard_lector LOGIN;
                    GRANT SELECT ON ALL TABLES IN SCHEMA public TO dashboard_lector;
                    CREATE ROLE dashboard_publicador LOGIN;
                    GRANT USAGE ON SCHEMA dashboard_spark TO dashboard_publicador;
                    GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA dashboard_spark TO dashboard_publicador;
                    CREATE ROLE dashboard_publicador_parcial LOGIN;
                    GRANT USAGE ON SCHEMA dashboard_spark TO dashboard_publicador_parcial;
                    GRANT SELECT, INSERT ON dashboard_spark.ejecucion TO dashboard_publicador_parcial;
                    INSERT INTO public.medicion (id_sensor, id_variable, fecha_utc, valor, fuente) VALUES
                      ('DEMO-S001', 900001, '2025-01-01 12:00:00+00', -1.250001, 'origen no clasificado');
                """)
        cls.config = Config(mode="Conectado", pg_dsn=cls._dsn("dashboard_lector"))

    @classmethod
    def _dsn(cls, role):
        return (f"host={cls.socket} port={cls.port} user={role} dbname=postgres"
                " passfile=/dev/null password=unused")

    @classmethod
    def _tool(cls, command, *args):
        result = subprocess.run(
            [str(cls.binaries / command), *map(str, args)], text=True,
            env=cls.process_env, capture_output=True, timeout=30,
        )
        if result.returncode:
            log = cls.log.read_text() if cls.log.exists() else ""
            raise RuntimeError(f"{command} terminó con código {result.returncode}.\n"
                               f"{result.stdout}\n{result.stderr}\n{log}")

    def test_health_and_transaction_read_only(self):
        self.assertIn("Q01–Q10", postgres.health(self.config))
        with postgres._reader(self.config) as cursor:
            cursor.execute("SHOW transaction_read_only")
            self.assertEqual(cursor.fetchone(), ("on",))

    def test_all_queries_match_the_original_sql(self):
        def sorted_rows(rows):
            return sorted(rows, key=repr)

        with postgres._reader(self.config) as cursor:
            for query_id in sorted(postgres.SUPPORTED_FILTERS):
                with self.subTest(query=query_id):
                    folder = "consultas" if query_id.startswith("Q") else "complementarias"
                    source = (_ROOT / "postgres" / folder / f"{query_id}.sql").read_text(encoding="utf-8")
                    script = "\n".join(line for line in source.splitlines() if not line.lstrip().startswith("--"))
                    first, _, remaining = script.partition(";")
                    cursor.execute(first)
                    columns = tuple(column.name for column in cursor.description)
                    original = [dict(zip(columns, row, strict=True)) for row in cursor]
                    rows, info = postgres.execute(SimpleNamespace(id=query_id), Filters(), {}, self.config)
                    self.assertEqual(sorted_rows(rows), sorted_rows(original))
                    self.assertEqual(tuple(info["columns"]), columns)
                    if query_id == "Q06":
                        cursor.execute(remaining)
                        self.assertEqual(info["sin_fecha_instalacion"], cursor.fetchone()[0])

    def test_filters_catalog_semantics_pagination_and_timezone(self):
        query = SimpleNamespace(id="Q07")
        date = datetime(2026, 1, 1, tzinfo=timezone.utc)
        rows, metadata = postgres.execute(query, Filters(desde=date, zona="DEMO-Z004"), {}, self.config)
        self.assertEqual([row["id_sensor"] for row in rows], ["DEMO-S010"])
        self.assertEqual(metadata["applied_filters"], {"zona": "DEMO-Z004"})
        window = Filters.from_dates(date.date(), date.date(), zona="DEMO-Z001")
        rows, metadata = postgres.execute(SimpleNamespace(id="Q10"), window, {}, self.config)
        self.assertEqual({row["id_sensor"]: row["cantidad_mediciones"] for row in rows},
                         {"DEMO-S001": 0, "DEMO-S002": 0})
        self.assertEqual(metadata["applied_filters"]["desde"], date)
        rows, _ = postgres.execute(SimpleNamespace(id="Q05"), Filters(), {"offset": 20}, self.config)
        self.assertEqual(rows, [])
        rows, _ = postgres.execute(SimpleNamespace(id="Q03"), Filters(zona="inyección' --"), {}, self.config)
        self.assertEqual([(row["estado"], row["cantidad_sensores"]) for row in rows],
                         [("activo", 0), ("inactivo", 0)])

    def test_overview_exact_utc_and_provenance(self):
        default = postgres.overview(Filters(), self.config)
        self.assertEqual(default["catalog"], {"sensores": 10, "activos": 7, "inactivos": 3})
        self.assertEqual(default["observations"]["mediciones"], 101)
        self.assertEqual(default["observations"]["naturalezas"], 2)
        self.assertFalse(default["truncated"])
        self.assertEqual({row["naturaleza"] for row in default["series"]}, {"sintetico", "desconocido"})
        self.assertEqual(sum(row["cantidad"] for row in default["distribution"]), 101)
        self.assertTrue(all(row["tipo"] and row["fuente"] for row in default["distribution"]))
        synthetic = postgres.overview(Filters(naturaleza="sintetico", fuente=_SEED_SOURCE), self.config)
        self.assertEqual(synthetic["observations"]["mediciones"], 100)
        self.assertEqual(synthetic["observations"]["sensores_con_lecturas"], 8)
        self.assertTrue(all(row["periodo"].utcoffset().total_seconds() == 0 for row in synthetic["series"]))
        unknown = postgres.overview(Filters(naturaleza="desconocido", zona="DEMO-Z001"), self.config)
        self.assertEqual(unknown["totals"][0]["suma"], Decimal("-1.250001"))
        self.assertEqual(unknown["map"][0]["zona"], "DEMO-Z001")
        rows, truncated = postgres.observation_volume(Filters(naturaleza="sintetico"), self.config, "day")
        self.assertFalse(truncated)
        self.assertEqual(sum(row["cantidad"] for row in rows), 100)
        with self.assertRaises(NoCoverage):
            postgres.observation_volume(Filters(), self.config, "minute")

    def test_range_partition_prunes_nonmatching_year_in_fixture(self):
        with closing(self.connect(self._dsn("dashboard_owner"))) as owner:
            with owner, owner.cursor() as cursor:
                cursor.execute("""
                    CREATE TEMP TABLE dashboard_particiones (
                        fecha_utc timestamptz NOT NULL, valor numeric(18,6) NOT NULL
                    ) PARTITION BY RANGE (fecha_utc);
                    CREATE TEMP TABLE dashboard_part_2025 PARTITION OF dashboard_particiones
                        FOR VALUES FROM ('2025-01-01 00:00+00') TO ('2026-01-01 00:00+00');
                    CREATE TEMP TABLE dashboard_part_2026 PARTITION OF dashboard_particiones
                        FOR VALUES FROM ('2026-01-01 00:00+00') TO ('2027-01-01 00:00+00');
                    INSERT INTO dashboard_particiones VALUES
                        ('2025-03-01 12:00+00', 2.25), ('2025-12-31 23:59+00', -1.25),
                        ('2026-01-01 00:00+00', 5.00);
                """)
                query = """SELECT SUM(valor), COUNT(*) FROM dashboard_particiones
                           WHERE fecha_utc >= %s AND fecha_utc < %s"""
                dates = ("2025-01-01 00:00+00", "2026-01-01 00:00+00")
                cursor.execute(query, dates)
                self.assertEqual(cursor.fetchone(), (Decimal("1.000000"), 2))
                cursor.execute("EXPLAIN (FORMAT JSON) " + query, dates)
                plan = repr(cursor.fetchone()[0])
                self.assertIn("dashboard_part_2025", plan)
                self.assertNotIn("dashboard_part_2026", plan)

    @staticmethod
    def _manifest(run_id, *, count=2):
        return {
            "version_contrato": "smartcity.spark.salidas.v1", "run_id": run_id, "consulta": "S01",
            "snapshot_id": "fixture-aislado", "motor": "Apache Spark", "version_motor": "4.0.1",
            "fecha_ejecucion_utc": "2026-12-01T00:00:00Z", "cantidad_resultados": count,
            "esquema_salida": {"fields": [
                {"name": "sensor_id", "type": "string", "nullable": False},
                {"name": "cantidad_lecturas", "type": "long", "nullable": False},
            ], "type": "struct"},
            "parametros": {}, "filtros": {}, "metodo_analitico": "conteo", "estado": "COMPLETADO",
        }

    def test_publication_is_idempotent_and_rejects_changed_run(self):
        rows = [{"sensor_id": "B", "cantidad_lecturas": 6}, {"sensor_id": "A", "cantidad_lecturas": 7}]
        manifest = self._manifest("fixture-idempotente")
        with closing(self.connect(self._dsn("dashboard_publicador"))) as writer:
            self.assertTrue(_store(writer, manifest, iter(rows)))
            self.assertFalse(_store(writer, manifest, reversed(rows)))
            with self.assertRaises(ValueError):
                _store(writer, manifest, [dict(rows[0], cantidad_lecturas=8), rows[1]])
            with writer, writer.cursor() as cursor:
                cursor.execute("SELECT COUNT(*) FROM dashboard_spark.agregado WHERE run_id=%s", (manifest["run_id"],))
                self.assertEqual(cursor.fetchone(), (2,))

    def test_publication_rejects_duplicates_and_rolls_back_failed_insert(self):
        row = {"sensor_id": "A", "cantidad_lecturas": 7}
        with closing(self.connect(self._dsn("dashboard_publicador"))) as writer:
            with self.assertRaises(ValueError):
                _store(writer, self._manifest("fixture-duplicados"), [row, row])
        with closing(self.connect(self._dsn("dashboard_publicador_parcial"))) as limited:
            with self.assertRaises(self.pg_error):
                _store(limited, self._manifest("fixture-rollback", count=1), [row])
            with limited, limited.cursor() as cursor:
                cursor.execute("SELECT COUNT(*) FROM dashboard_spark.ejecucion WHERE run_id='fixture-rollback'")
                self.assertEqual(cursor.fetchone(), (0,))

    def test_publishes_monthly_spark_parquet_with_nullable_hour(self):
        root = _ROOT / "spark" / "salidas" / "dashboard-demo"
        approved = root / "aprobados.json"
        if not approved.exists():
            self.skipTest("Prepara el Parquet genuino con app.prepare_spark_demo.")
        run_id = json.loads(approved.read_text(encoding="utf-8"))["S09"]
        with closing(self.connect(self._dsn("dashboard_publicador"))) as writer:
            self.assertTrue(publicar_run(root / run_id, writer))
            self.assertFalse(publicar_run(root / run_id, writer))
            with writer, writer.cursor() as cursor:
                cursor.execute("""
                    SELECT COUNT(*), COUNT(*) FILTER (WHERE datos->'hora' = 'null'::jsonb)
                    FROM dashboard_spark.agregado WHERE run_id=%s
                """, (run_id,))
                self.assertEqual(cursor.fetchone(), (40, 40))
