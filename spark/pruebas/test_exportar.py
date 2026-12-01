"""Parser compartido y tramo archivo→contrato→consulta→exportación→lectura."""
import io
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path

from pyspark.sql import SparkSession

from spark.cli import crear_parser, validar_argumentos
from spark.exportar import crear_parser_exportacion, exportar_argumentos, metadatos
from spark.publicacion import leer_publicacion
from spark.entrada import leer_lecturas

MUESTRA = Path(__file__).resolve().parents[1] / "datos_muestra/lecturas_sinteticas.jsonl"


class ArgumentosExportarTest(unittest.TestCase):
    def test_s01_sigue_predeterminada_en_ambas_cli(self):
        base = ["--entrada", str(MUESTRA), "--formato", "jsonl"]
        a = crear_parser().parse_args(base)
        b = crear_parser_exportacion().parse_args(base + ["--salida", "/tmp/demo", "--run-id", "r", "--snapshot-id", "s"])
        self.assertEqual((a.consulta, b.consulta, a.limite), ("S01", "S01", 20))
        self.assertFalse(hasattr(b, "limite"))

    def test_parametros_efectivos_y_naturaleza(self):
        p = crear_parser_exportacion()
        base = ["--entrada", str(MUESTRA), "--formato", "jsonl", "--salida", "/tmp/demo", "--run-id", "r", "--snapshot-id", "s"]
        for consulta, extras, clave, valor in (
            ("S03", [], "granularidad", "dia"), ("S06", [], "ventana_periodos", 3),
            ("S04", ["--variable-x", "pm25", "--variable-y", "pm10"], "min_pares", 3),
            ("S07", ["--umbral-z", "2"], "umbral_z", 2.0),
            ("S09", ["--anio-base", "2025", "--anio-comparacion", "2026"], "perfil", "mes")):
            with self.subTest(consulta=consulta):
                a = p.parse_args(base+["--consulta", consulta, "--datos", "sinteticos"]+extras)
                validar_argumentos(p, a)
                parametros, filtros = metadatos(a)
                self.assertEqual(parametros[clave], valor)
                self.assertIs(filtros["sintetico"], True)
                if consulta == "S09":
                    self.assertNotIn("desde", filtros)

    def test_opciones_incompatibles_rechazadas_antes_de_jvm(self):
        p = crear_parser_exportacion()
        base = ["--entrada", str(MUESTRA), "--formato", "jsonl", "--salida", "/tmp/demo", "--run-id", "r", "--snapshot-id", "s"]
        for extras in (["--consulta", "S04"], ["--consulta", "S09"], ["--ventana-periodos", "2"],
                       ["--consulta", "S07", "--granularidad", "dia"]):
            with self.subTest(extras=extras), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
                validar_argumentos(p, p.parse_args(base+extras))
            self.assertEqual(error.exception.code, 2)


class IntegracionExportarTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-exportar")
            .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC").config("spark.sql.timestampType", "TIMESTAMP_LTZ")
            .config("spark.sql.ansi.enabled", "true").getOrCreate())
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def args(self, entrada, formato, salida, run, extras=()):
        p = crear_parser_exportacion()
        a = p.parse_args(["--entrada", str(entrada), "--formato", formato, "--salida", str(salida),
                          "--run-id", run, "--snapshot-id", "ocho-sinteticas", *extras])
        validar_argumentos(p, a)
        return a

    def test_jsonl_a_parquet_jsonl_con_conteos_y_filtros(self):
        with tempfile.TemporaryDirectory() as tmp:
            args = self.args(MUESTRA, "jsonl", tmp, "jsonl", ["--zona-id", "DEMO-Z1", "--datos", "sinteticos"])
            exportar_argumentos(self.spark, args)
            for formato in ("parquet", "jsonl"):
                r, m = leer_publicacion(self.spark, Path(tmp)/"jsonl", formato)
                self.assertEqual([tuple(x) for x in r.orderBy("sensor_id").collect()], [("DEMO-SA", 3), ("DEMO-SC", 2)])
                self.assertEqual(m["filtros"]["zona_id"], "DEMO-Z1")

    def test_parquet_a_ambos_formatos_y_resultados_equivalentes(self):
        with tempfile.TemporaryDirectory() as tmp:
            raiz = Path(tmp)
            leer_lecturas(self.spark, str(MUESTRA), "jsonl").write.parquet(str(raiz/"entrada"))
            exportar_argumentos(self.spark, self.args(raiz/"entrada", "parquet", raiz/"salidas", "parquet"))
            r, m = leer_publicacion(self.spark, raiz/"salidas/parquet", "jsonl")
            self.assertEqual([tuple(x) for x in r.orderBy("sensor_id").collect()], [("DEMO-SA", 3), ("DEMO-SB", 3), ("DEMO-SC", 2)])
            self.assertEqual(m["cantidad_resultados"], 3)

    def test_entrada_invalida_no_produce_publicacion(self):
        with tempfile.TemporaryDirectory() as tmp:
            raiz = Path(tmp)
            leer_lecturas(self.spark, str(MUESTRA), "jsonl").drop("valor").write.parquet(str(raiz/"invalida"))
            with self.assertRaisesRegex(ValueError, "Falta columna"):
                exportar_argumentos(self.spark, self.args(raiz/"invalida", "parquet", raiz/"salida", "r"))
            self.assertFalse((raiz/"salida/r").exists())


if __name__ == "__main__":
    unittest.main()
