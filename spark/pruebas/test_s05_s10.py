"""Regresiones de ranking, perfil y reporte con un Spark local y fixtures."""

import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from spark.cli import validar_argumentos
from spark.consultas.S03 import evolucion_temporal
from spark.consultas.S05 import perfil_horario_movilidad, ranking_zonas
from spark.consultas.S06 import tendencias_temporales
from spark.contrato import ESQUEMA_LECTURAS
from spark.exportar import crear_parser_exportacion, exportar_argumentos, metadatos
from spark.publicacion import leer_publicacion, publicar
from spark.reporte_consolidado import consolidar_publicaciones


def lectura(i, zona, hora, fuente="fixture", sintetico=True, variable="trafico_prueba"):
    return (
        f"id-{i}", f"sensor-{zona}", zona, "movilidad_prueba", variable, Decimal("1.25"),
        "unidad_prueba", datetime(2025, 1, 1, hora, tzinfo=timezone.utc), fuente, sintetico,
    )


class ArgumentosFabioTest(unittest.TestCase):
    def test_ranking_y_reporte_reciben_metadatos_aplicables(self):
        parser = crear_parser_exportacion()
        exportacion = ["--salida", "/tmp/salidas", "--run-id", "reporte", "--snapshot-id", "snap"]
        ranking = parser.parse_args(["--consulta", "S05", "--entrada", "fixture", "--formato", "jsonl",
                                    "--fuente", "fixture", "--datos", "sinteticos", *exportacion])
        validar_argumentos(parser, ranking)
        parametros, filtros = metadatos(ranking)
        self.assertEqual(parametros, {"perfil_movilidad": False})
        self.assertEqual((filtros["fuente"], filtros["sintetico"]), ("fixture", True))
        reporte = parser.parse_args(["--consulta", "S10", "--publicaciones", "/tmp/runs",
                                    "--run-origen", "s05", *exportacion])
        validar_argumentos(parser, reporte)
        self.assertEqual(metadatos(reporte), ({}, {}))
        for extras in (["--desde", "2025-01-01T00:00:00Z"], ["--zona-id", "A"], ["--datos", "reales"]):
            extra = parser.parse_args(["--consulta", "S10", "--publicaciones", "/tmp/runs",
                                      "--run-origen", "s05", *exportacion, *extras])
            with self.subTest(extras=extras), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                validar_argumentos(parser, extra)


class SparkFabioTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sesion = (SparkSession.builder.master("local[2]").appName("test-S05-S10")
                      .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
                      .config("spark.sql.session.timeZone", "UTC")
                      .config("spark.sql.timestampType", "TIMESTAMP_LTZ").getOrCreate())
        cls.addClassCleanup(cls.sesion.stop)
        cls.sesion.sparkContext.setLogLevel("ERROR")
        cls.lecturas = cls.sesion.createDataFrame([
            lectura(1, "B", 0), lectura(2, "A", 0), lectura(3, "C", 1),
            lectura(4, "B", 1, "otra"), lectura(5, "A", 1, sintetico=False),
            lectura(6, "A", 2, variable="otra_variable"),
        ], ESQUEMA_LECTURAS)

    def test_ranking_aplica_filtros_antes_de_agregar_y_resuelve_empates(self):
        resultado = ranking_zonas(
            self.lecturas, desde="2025-01-01T00:00:00Z", hasta="2025-01-01T01:00:00Z",
            fuente="fixture", sintetico=True, variable="trafico_prueba", tipo_sensor="movilidad_prueba",
        )
        self.assertEqual([tuple(fila) for fila in resultado.collect()], [
            ("A", "fixture", True, 1, 1), ("B", "fixture", True, 1, 2),
        ])
        grupos = [(fila.fuente, fila.sintetico, fila.zona_id) for fila in ranking_zonas(self.lecturas)
                  .where("posicion = 1").collect()]
        self.assertEqual(grupos, [("fixture", False, "A"), ("fixture", True, "A"), ("otra", True, "B")])
        filtro_vacio = ranking_zonas(self.lecturas, zona_id="no-existe")
        self.assertEqual(filtro_vacio.schema, resultado.schema)
        self.assertEqual(filtro_vacio.count(), 0)

    def test_perfil_horario_cuenta_observaciones_de_variable_explicita(self):
        resultado = perfil_horario_movilidad(self.lecturas, variable="trafico_prueba", fuente="fixture", sintetico=True)
        horas = resultado.select(F.hour("periodo_inicio").alias("hora"), "zona_id", "cantidad_lecturas")
        self.assertEqual([tuple(fila) for fila in horas.collect()], [(0, "A", 1), (0, "B", 1), (1, "C", 1)])
        with self.assertRaises(ValueError):
            perfil_horario_movilidad(self.lecturas, variable=" ")

    def test_s10_valida_lecturas_publicadas_y_preserva_ambitos_y_vacios(self):
        with tempfile.TemporaryDirectory() as temporal:
            raiz = Path(temporal)
            publicar(ranking_zonas(self.lecturas, fuente="fixture", sintetico=True), consulta="S05",
                     salida=raiz, run_id="ranking", snapshot_id="snap", filtros={"fuente": "fixture", "sintetico": True})
            publicar(evolucion_temporal(self.lecturas, zona_id="ausente"), consulta="S03",
                     salida=raiz, run_id="serie-vacia", snapshot_id="snap", filtros={"zona_id": "ausente"})
            publicar(tendencias_temporales(self.lecturas, granularidad="hora"), consulta="S06",
                     salida=raiz, run_id="tendencias", snapshot_id="snap", parametros={"granularidad": "hora"})

            parser = crear_parser_exportacion()
            args = parser.parse_args(["--consulta", "S10", "--publicaciones", str(raiz), "--run-origen", "ranking",
                                     "--run-origen", "serie-vacia", "--run-origen", "tendencias", "--salida", str(raiz),
                                     "--run-id", "reporte", "--snapshot-id", "snap"])
            validar_argumentos(parser, args)
            manifiesto = exportar_argumentos(self.sesion, args)
            self.assertEqual((manifiesto["consulta"], manifiesto["cantidad_resultados"]), ("S10", 9))

            for formato in ("parquet", "jsonl"):
                salida, _ = leer_publicacion(self.sesion, raiz / "reporte", formato)
                filas = {fila.consulta: fila for fila in salida.collect()}
                self.assertEqual((filas["S05"].estado, filas["S05"].cantidad_resultados, filas["S05"].zonas_distintas),
                                 ("COMPLETADO", 3, 3))
                self.assertTrue(json.loads(filas["S05"].filtros_json)["sintetico"])
                self.assertEqual((filas["S03"].estado, filas["S03"].cantidad_resultados), ("VACIO", 0))
                self.assertEqual(filas["S06"].filas_con_cobertura, 0)
                self.assertIsNotNone(filas["S06"].primer_instante_resultado_utc)
                self.assertEqual(filas["S01"].estado, "SIN_PUBLICACION")
                self.assertEqual((filas["S02"].estado, filas["S08"].estado), ("SIN_PUBLICACION", "SIN_PUBLICACION"))
                self.assertIsNone(filas["S02"].cantidad_resultados)

            with self.assertRaisesRegex(ValueError, "misma instantánea"):
                consolidar_publicaciones(self.sesion, raiz, ["ranking"], snapshot_id="otra")
            with self.assertRaises(ValueError):
                consolidar_publicaciones(self.sesion, raiz, ["../ranking"])
            with self.assertRaises(ValueError):
                consolidar_publicaciones(self.sesion, raiz, ["ranking", "ranking"])


if __name__ == "__main__":
    unittest.main()
