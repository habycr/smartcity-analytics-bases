"""Contratos de lectura MongoDB y Hive con conexiones aisladas."""

import importlib.util
import unittest
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from app.adapters import hive, mongo
from app.contracts import Filters, NoCoverage, Unavailable


START = datetime(2025, 1, 1, tzinfo=UTC)
END = datetime(2025, 1, 3, tzinfo=UTC)


class MongoContractTest(unittest.TestCase):
    def test_query_ids_use_expected_collections_and_stable_server_limits(self):
        expected = {
            "Q01": ("lecturas", "find"), "Q02": ("lecturas", "find"),
            "Q03": ("lecturas", "aggregate"), "Q04": ("eventos", "find"),
            "Q05": ("alertas", "aggregate"), "Q06": ("lecturas", "aggregate"),
            "Q07": ("lecturas", "aggregate"), "Q08": ("incidentes", "aggregate"),
            "Q09": ("lecturas", "aggregate"), "Q10": ("lecturas", "find"),
        }
        filters = Filters(desde=START, hasta=END, variable="pm25", zona="EPA-01", naturaleza="real")
        config = SimpleNamespace(mongo_db="fixture", timeout=3)
        for query_id, (collection_name, method) in expected.items():
            with self.subTest(query_id=query_id), patch.object(mongo, "_client") as factory:
                client = factory.return_value.__enter__.return_value
                database = client.__getitem__.return_value
                database.list_collection_names.return_value = [collection_name]
                collection = database.__getitem__.return_value
                rows, metadata = mongo.execute(
                    SimpleNamespace(id=query_id), filters,
                    {"sensor_id": "sensor-a", "unidad": "µg/m³", "limit": 15, "offset": 30}, config,
                )
                self.assertEqual(rows, [])
                self.assertEqual(metadata["coleccion"], collection_name)
                database.__getitem__.assert_called_once_with(collection_name)
                args, kwargs = getattr(collection, method).call_args
                if method == "find":
                    match = args[0]
                    self.assertEqual(kwargs["sort"][-1], ("_id", 1))
                    self.assertEqual(kwargs["limit"], 15)
                    self.assertEqual(kwargs["skip"], 30)
                    self.assertEqual(kwargs["max_time_ms"], 3000)
                else:
                    pipeline = args[0]
                    match = pipeline[0]["$match"]
                    self.assertEqual(pipeline[-2:], [{"$skip": 30}, {"$limit": 15}])
                    self.assertEqual(kwargs["maxTimeMS"], 3000)
                self.assertEqual(match["fecha_utc"], {"$gte": START, "$lt": END})
                self.assertEqual(match["sintetico"], False)
                if query_id == "Q04":
                    self.assertEqual(match["severidad"], "critica")
                getattr(collection, method).return_value.close.assert_called_once()

    def test_daily_average_preserves_provenance_and_utc_dimensions(self):
        group = mongo._pipeline("Q09", {"variable": "pm25"}, 10, 0)[1]["$group"]
        self.assertEqual(group["_id"], {
            "dia": {"$dateToString": {"format": "%Y-%m-%d", "date": "$fecha_utc", "timezone": "UTC"}},
            "zona_id": "$zona_id", "variable": "$variable", "unidad": "$unidad",
            "fuente": "$fuente", "sintetico": "$sintetico", "unidad_original": "$procedencia.unidad_original",
        })
        self.assertEqual(group["promedio"], {"$avg": "$valor"})
        self.assertEqual(group["cantidad"], {"$sum": 1})

    def test_query_requirements_fail_before_connecting(self):
        with patch.object(mongo, "_client") as client:
            for query_id in ("Q01", "Q02", "Q09"):
                with self.subTest(query_id=query_id), self.assertRaises(NoCoverage):
                    mongo.execute(SimpleNamespace(id=query_id), Filters(), {}, None)
            with self.assertRaises(NoCoverage):
                mongo.execute(SimpleNamespace(id="Q03"), Filters(), {"limit": 0}, None)
            client.assert_not_called()

    def test_unsupported_dimensions_and_missing_collection_are_explicit(self):
        match, ignored = mongo._criteria("Q04", "eventos", Filters(tipo="meteorologia", variable="pm25"), {})
        self.assertEqual(match, {"severidad": "critica"})
        self.assertEqual(set(ignored), {"tipo", "variable"})
        with patch.object(mongo, "_client") as factory:
            database = factory.return_value.__enter__.return_value.__getitem__.return_value
            database.list_collection_names.return_value = []
            with self.assertRaisesRegex(Unavailable, "Falta la colección"):
                mongo.execute(SimpleNamespace(id="Q04"), Filters(), {}, SimpleNamespace(mongo_db="fixture", timeout=3))

    @unittest.skipUnless(importlib.util.find_spec("pymongo"), "La prueba BSON requiere PyMongo.")
    def test_bson_and_strict_threshold_keep_decimal_precision(self):
        from bson import ObjectId
        from bson.decimal128 import Decimal128

        ident = ObjectId("000000000000000000000001")
        exact = Decimal("-0.102030405060708090001")
        match, _ = mongo._criteria("Q10", "lecturas", Filters(), {"umbral": str(exact), "valor_max": 50})
        self.assertEqual(match["valor"]["$gt"].to_decimal(), exact)
        self.assertEqual(match["valor"]["$lte"].to_decimal(), 50)
        row = mongo._row({"_id": ident, "valor": Decimal128(exact), "fecha_utc": START, "sintetico": False})
        self.assertEqual(row["_id"], str(ident))
        self.assertEqual(row["valor"], exact)
        self.assertEqual(row["fecha_utc"], START)
        self.assertEqual(row["naturaleza"], "real")


class HiveContractTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.config = SimpleNamespace(hive_query_dir=Path(directory.name))
        self.example = (
            "-- consulta de prueba para el adaptador\n"
            "SELECT zone, cnt FROM fixture WHERE (zone = %(zona)s OR %(zona)s IS NULL) "
            "AND ts >= %(desde)s ORDER BY zone LIMIT %(offset)s, %(limit)s;"
        )

    def test_missing_contract_and_unknown_ids_never_connect(self):
        with patch.object(hive, "_connect") as connection:
            for query_id in ("H01", "H99", "../H01"):
                with self.subTest(query_id=query_id), self.assertRaises(Unavailable):
                    hive.execute(SimpleNamespace(id=query_id), Filters(), {}, self.config)
            connection.assert_not_called()

    def test_rejects_unbounded_non_read_and_multiple_statements(self):
        path = self.config.hive_query_dir / "H01.sql"
        invalid = (
            self.example.replace("LIMIT %(offset)s, %(limit)s", ""),
            "TRUNCATE TABLE prueba;",
            self.example + " SELECT 2;",
            "WITH x AS (SELECT 1) INSERT INTO TABLE fixture SELECT 1 "
            "ORDER BY 1 LIMIT %(offset)s, %(limit)s;",
            self.example.replace("%(zona)s", "%(tabla)s"),
        )
        for text in invalid:
            with self.subTest(sql=text), patch.object(hive, "_connect") as connection:
                path.write_text(text, encoding="utf-8")
                with self.assertRaisesRegex(Unavailable, "SELECT de solo lectura"):
                    hive.execute(SimpleNamespace(id="H01"), Filters(), {}, self.config)
                connection.assert_not_called()

    def test_binds_only_supported_parameters_and_closes_resources(self):
        path = self.config.hive_query_dir / "H01.sql"
        path.write_text(self.example, encoding="utf-8")
        self.assertEqual(hive.supported_filters(self.config, "H01"), {"zona", "desde"})
        connection = MagicMock()
        cursor = connection.cursor.return_value
        cursor.description = [("zone",), ("cnt",)]
        cursor.fetchmany.return_value = [("EPA-01", 8)]
        with patch.object(hive, "_connect", return_value=connection):
            rows, metadata = hive.execute(
                SimpleNamespace(id="H01"), Filters(desde=START, zona="EPA-01", tipo="sensor"),
                {"limit": 10, "offset": 20}, self.config,
            )
        cursor.execute.assert_called_once_with(self.example, {
            "zona": "EPA-01", "desde": START.replace(tzinfo=None), "limit": 10, "offset": 20,
        })
        cursor.fetchmany.assert_called_once_with(10)
        self.assertEqual(rows, [{"zone": "EPA-01", "cnt": 8}])
        self.assertEqual(metadata["filtros_no_aplicables"], ["tipo"])
        cursor.close.assert_called_once()
        connection.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
