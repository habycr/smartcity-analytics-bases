"""Spark real; Mongo real SOLO con base de pruebas explícita y colección propia."""
import copy
import json
import os
import tempfile
import unittest
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from bson.decimal128 import Decimal128
from pymongo import MongoClient
from pyspark.sql import SparkSession

from benchmarks.comparar import comparar
from benchmarks.contrato_resultados import VERSION, entorno, resumir, validar_registro
from benchmarks.ejecutar_mongo import ejecutar as ejecutar_mongo
from benchmarks.ejecutar_spark import ejecutar as ejecutar_spark
from benchmarks.mongo import conectar, normalizar_documento, pipeline
from benchmarks.semantica import (CAMPOS_POBLACION, Huella, huella_df, json_intercambio,
    normalizar_filtros, normalizar_resultado_mongo, operacion_spark)
from benchmarks.snapshot import extraer, leer_snapshot
from spark.contrato import ESQUEMA_LECTURAS
from spark.pruebas.test_s03 import lectura


def muestra():
    return [lectura(i, fecha, valor, sensor_id=sensor, **campos) for i, (fecha, valor, sensor, campos) in enumerate([
        ("2024-12-31T23:59:59.999Z", "-1.000001", "DEMO-B", {}),
        ("2025-01-01T00:00:00Z", "1.000001", "DEMO-A", {}),
        ("2025-01-01T12:00:00Z", "2.000002", "DEMO-A", {}),
        ("2025-01-01T12:00:00Z", "2.000002", "DEMO-A", {}),
        ("2025-01-01T23:59:59.999Z", "3.000003", "DEMO-B", {}),
        ("2025-01-02T00:00:00Z", "4.000004", "DEMO-B", {}),
        ("2025-01-01T12:00:00Z", "10", "DEMO-C", {"variable": "pm10"}),
        ("2025-01-01T12:00:00Z", "20", "DEMO-C", {"fuente": "SIMULACION B"}),
        ("2025-01-01T12:00:00Z", "30", "DEMO-C", {"zona_id": "DEMO-Z2", "sintetico": False}),
    ])]  # False prueba una etiqueta; todo este fixture es artificial.


def registro():
    h = {"filas": 0, "sumas_sha256": ["0"]*4}
    return {"version_contrato": VERSION, "run_id": "prueba-1", "tecnologia": "Spark",
        "consulta": "sensores", "variante": "base", "repeticion": 1, "fecha_utc": "2026-11-30T00:00:00Z",
        "version_motor": "prueba_contrato", "entorno": entorno(), "configuracion": {},
        "registros_entrada": 0, "cantidad_resultados": 0, "snapshot_id": "prueba",
        "huella_entrada": h, "huella_resultado": copy.deepcopy(h), "filtros": {}, "plan": "prueba",
        "segundos": {"lectura_validacion": None, "procesamiento": None, "escritura": None, "total": 1.0},
        "estado": "OK", "validacion": {}, "advertencias": [], "errores": [], "alcance_medicion": "prueba_contrato"}


class ContratoBenchmarkTest(unittest.TestCase):
    def test_contrato_valido_y_recursos(self):
        self.assertIs(validar_registro(r := registro()), r)
        self.assertGreater(r["entorno"]["cpu_logicas"], 0)

    def test_contrato_rechaza_faltantes_y_metricas_invalidas(self):
        for cambio in ({"tecnologia": "HDFS_transferencia"}, {"cantidad_resultados": -1},
                       {"repeticion": 0}, {"fecha_utc": "2026-01-01T00:00:00"},
                       {"run_id": "../fuera"}, {"segundos": {"total": -1}}):
            with self.subTest(cambio=cambio), self.assertRaises(ValueError):
                validar_registro({**registro(), **cambio})
        r = registro()
        del r["plan"]
        with self.assertRaises(ValueError):
            validar_registro(r)

    def test_duraciones_nan_inf_booleanos(self):
        for valor in (float("nan"), float("inf"), True, -1, None):
            r = registro()
            r["segundos"]["total"] = valor
            with self.subTest(valor=valor), self.assertRaises(ValueError):
                validar_registro(r)

    def test_estadisticas_reales_del_vector(self):
        r = resumir([1, 2, 3])
        self.assertEqual((r["minimo"], r["mediana"], r["maximo"], r["media"]), (1, 2, 3, 2))
        self.assertAlmostEqual(r["desviacion_poblacional"], (2/3)**.5)
        with self.assertRaises(ValueError):
            resumir([])

    def test_snapshots_diferentes_no_comparables(self):
        a, b = registro(), registro()
        b.update(tecnologia="MongoDB", snapshot_id="otra")
        self.assertEqual(comparar([a, b])["comparaciones"][0]["estado"], "NO_COMPARABLE")

    def test_mismo_nombre_distinta_poblacion_no_comparable(self):
        a, b = registro(), registro()
        b["tecnologia"] = "Hive"
        b["huella_entrada"]["sumas_sha256"][0] = "1"
        self.assertEqual(comparar([a, b])["comparaciones"][0]["estado"], "NO_COMPARABLE")

    def test_resultados_distintos_y_equivalentes(self):
        a, b = registro(), registro()
        b["tecnologia"] = "MongoDB"
        self.assertEqual(comparar([a, b])["comparaciones"][0]["estado"], "EQUIVALENTE")
        b["huella_resultado"]["sumas_sha256"][0] = "1"
        self.assertEqual(comparar([a, b])["comparaciones"][0]["estado"], "RESULTADOS_DISTINTOS")

    def test_repeticiones_duplicadas_rechazadas(self):
        with self.assertRaises(ValueError):
            comparar([registro(), registro()])
        self.assertFalse(comparar([registro()])["resumenes"][0]["repeticiones_suficientes"])

    def test_filtros_utc_y_configuracion_invalida(self):
        f = normalizar_filtros("sensores", {"desde": "2024-12-31T18:00:00-06:00"})
        self.assertEqual(f["desde"], "2025-01-01T00:00:00Z")
        for filtros in ({"desde": "2025-01-01"}, {"sintetico": "false"}, {"variable": "pm25"},
                        {"desde": "2025-01-01T00:00:00.000001Z", "hasta": "2025-01-01T00:00:00Z"}):
            with self.subTest(filtros=filtros), self.assertRaises(ValueError):
                normalizar_filtros("sensores", filtros)

    def test_bson_limites_submilisegundo_y_collation(self):
        m = pipeline("sensores", {"desde": "2025-01-01T00:00:00.000001Z", "hasta": "2025-01-01T00:00:00.001001Z"})[0]["$match"]
        self.assertEqual(m["fecha_utc"]["$gte"].microsecond, 1000)
        self.assertEqual(m["fecha_utc"]["$lt"].microsecond, 2000)

    def test_ausencia_configuracion_y_conexion_fallida_sin_secretos(self):
        with patch.dict(os.environ, {}, clear=True), self.assertRaisesRegex(ValueError, "Defina MONGO_URI"):
            conectar()
        with patch.dict(os.environ, {"MONGO_URI": "mongodb://usuario:secreto@127.0.0.1:1", "SMARTCITY_BENCH_DB": "prueba"}):
            with self.assertRaises(ValueError) as error:
                conectar(timeout_ms=200)
            self.assertNotIn("secreto", str(error.exception))
            self.assertNotIn("usuario", str(error.exception))

    def test_normalizacion_rechaza_double_nulos_exceso_precision(self):
        d = {**muestra()[0], "_id": "A", "valor": Decimal128("-0.123456")}
        self.assertEqual(normalizar_documento(d, "test", "lecturas")["valor"], "-0.123456")
        for valor in (None, 1.5, Decimal128("1.1234567"), Decimal128("NaN"), Decimal128("1000000000000")):
            with self.subTest(valor=valor), self.assertRaises(ValueError):
                normalizar_documento({**d, "valor": valor}, "test", "lecturas")

    def test_promedio_half_up_no_half_even(self):
        d = {"periodo_inicio": datetime(2025, 1, 1, tzinfo=timezone.utc),
             "valor_promedio": Decimal128("1.00000000005"),
             "valor_minimo": Decimal128("1.000000"), "valor_maximo": Decimal128("1.000001")}
        self.assertEqual(normalizar_resultado_mongo(d, "diaria")["valor_promedio"], "1.0000000001")


class SparkBenchmarkTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-J3")
            .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC").config("spark.sql.timestampType", "TIMESTAMP_LTZ")
            .config("spark.sql.ansi.enabled", "true").getOrCreate())
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.df = cls.spark.createDataFrame(muestra(), ESQUEMA_LECTURAS).cache()
        cls.df.count()
        cls.addClassCleanup(cls.df.unpersist)

    def test_conteos_empates_y_duplicados(self):
        self.assertEqual([tuple(r) for r in operacion_spark(self.df, "sensores", {}).collect()],
                         [("DEMO-A", 3), ("DEMO-B", 3), ("DEMO-C", 3)])

    def test_diaria_sql_dataframe_y_precision(self):
        a = operacion_spark(self.df, "diaria", {})
        b = operacion_spark(self.df, "diaria", {}, "sql")
        self.assertEqual(a.exceptAll(b).count() + b.exceptAll(a).count(), 0)
        d = a.where("periodo_inicio='2025-01-01' AND variable='pm25' AND fuente='SIMULACION S03 A' AND sintetico").first()
        self.assertEqual(d.valor_promedio, Decimal("2.0000020000"))
        self.assertEqual(d.cantidad_lecturas, 4)

    def test_filtros_limites_utc(self):
        f = {"desde": "2024-12-31T18:00:00-06:00", "hasta": "2025-01-02T00:00:00Z",
             "zona_id": "DEMO-Z1", "sintetico": True}
        self.assertEqual(sum(r.cantidad_lecturas for r in operacion_spark(self.df, "sensores", f).collect()), 6)

    def test_resultado_vacio_tipado(self):
        for caso in ("sensores", "diaria"):
            r = operacion_spark(self.df.limit(0), caso, {})
            self.assertEqual(huella_df(r), {"filas": 0, "sumas_sha256": ["0"]*4})
            self.assertIn("cantidad_lecturas", r.columns)

    def test_huella_python_spark_orden_particiones_duplicados(self):
        h = Huella()
        for r in json_intercambio(self.df.select(*CAMPOS_POBLACION)).collect():
            h.agregar(r.asDict())
        self.assertEqual(huella_df(self.df, True), h.resultado())
        self.assertEqual(huella_df(self.df.repartition(3), True), h.resultado())
        self.assertNotEqual(huella_df(self.df.limit(8), True), h.resultado())

    def test_variantes_y_plan_fisico(self):
        anterior = self.spark.conf.get("spark.sql.shuffle.partitions")
        try:
            for caso in ("sensores", "diaria"):
                self.spark.conf.set("spark.sql.shuffle.partitions", "8")
                a = huella_df(operacion_spark(self.df, caso, {}))
                self.spark.conf.set("spark.sql.shuffle.partitions", "2")
                self.assertEqual(a, huella_df(operacion_spark(self.df, caso, {})))
        finally:
            self.spark.conf.set("spark.sql.shuffle.partitions", anterior)

    def test_contrato_completo_antes_de_filtrar(self):
        with self.assertRaisesRegex(ValueError, "Falta columna"):
            operacion_spark(self.df.drop("valor"), "sensores", {"zona_id": "ausente"})


class MongoRealBenchmarkTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        base = os.environ.get("SMARTCITY_BENCH_TEST_DB", "")
        if not base.startswith("smartcity_bench_test_"):
            raise unittest.SkipTest("Defina SMARTCITY_BENCH_TEST_DB=smartcity_bench_test_<ejecucion> para Mongo real")
        SparkBenchmarkTest.setUpClass.__func__(cls)
        cls.cliente = MongoClient(os.environ.get("MONGO_URI", "mongodb://127.0.0.1:27017"),
                                 serverSelectionTimeoutMS=2000, tz_aware=True)
        cls.addClassCleanup(cls.cliente.close)
        cls.cliente.admin.command("ping")  # Una conexión fallida es ERROR, no PASS.
        cls.col = cls.cliente[base].create_collection("javier_" + uuid.uuid4().hex)
        cls.addClassCleanup(cls.col.drop)  # Únicamente nuestra colección recién creada.
        cls.col.insert_many([{**r, "_id": f"DEMO-{i}", "valor": Decimal128(r["valor"])} for i, r in enumerate(muestra())])

    def test_mongo_equivalencia_filtros_y_vacios(self):
        for caso in ("sensores", "diaria"):
            for f in ({}, {"sintetico": False}, {"zona_id": "ausente"},
                      {"desde": "2025-01-01T00:00:00.000001Z", "hasta": "2025-01-02T00:00:00Z"}):
                with self.subTest(caso=caso, filtros=f):
                    h = Huella()
                    for r in self.col.aggregate(pipeline(caso, f), collation={"locale": "simple"}):
                        h.agregar(normalizar_resultado_mongo(r, caso))
                    self.assertEqual(h.resultado(), huella_df(operacion_spark(self.df, caso, f)))

    def test_mongo_orden_con_empates(self):
        r = list(self.col.aggregate(pipeline("sensores", {}), collation={"locale": "simple"}))
        self.assertEqual([(x["sensor_id"], x["cantidad_lecturas"]) for x in r],
                         [("DEMO-A", 3), ("DEMO-B", 3), ("DEMO-C", 3)])

    def test_snapshot_deteccion_alteracion(self):
        with tempfile.TemporaryDirectory() as tmp:
            raiz = Path(tmp) / "snapshot"
            m = extraer(self.col, raiz, "fixture-J3")
            self.assertEqual(m["huella"], huella_df(self.df, True))
            self.assertEqual(leer_snapshot(raiz / "snapshot.json")[0]["snapshot_id"], "fixture-J3")
            with (raiz / "datos.jsonl").open("a") as f:
                f.write("{}\n")
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                leer_snapshot(raiz / "snapshot.json")

    def test_runners_metricas_tres_repeticiones_y_comparador(self):
        with tempfile.TemporaryDirectory() as tmp:
            raiz = Path(tmp)
            extraer(self.col, raiz / "snapshot", "fixture-J3-runners")
            ruta = raiz / "snapshot/snapshot.json"
            a = ejecutar_spark(self.spark, ruta, raiz / "spark")
            b = ejecutar_mongo(self.col, ruta, raiz / "mongo")
            self.assertEqual((len(a), len(b)), (12, 6))
            c = comparar(a+b)
            self.assertTrue(all(x["estado"] == "EQUIVALENTE" for x in c["comparaciones"]))
            self.assertTrue(all(x["repeticiones_suficientes"] for x in c["resumenes"]))
            self.assertTrue(all(x["segundos"]["procesamiento"] is None for x in b))
            # Se leen los resultados escritos, no solo se comprueba su existencia.
            for r in a:
                datos = self.spark.read.json(str(Path(r["plan"]).parent / "resultados"))
                self.assertEqual(datos.count(), r["cantidad_resultados"])


if __name__ == "__main__":
    unittest.main()
