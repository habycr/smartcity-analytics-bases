"""Comparación anual de celdas homólogas: fixtures sintéticos de dos años."""
import io
import unittest
from contextlib import redirect_stderr
from decimal import Decimal as D
from unittest.mock import patch

from pyspark.sql import SparkSession, functions as F, types as T

from spark.cli import main
from spark.contrato import ESQUEMA_LECTURAS
from spark.consultas.S09 import comparacion_anual as s09
from spark.pruebas.test_s03 import lectura


class ComparacionAnualTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-S09")
                     .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
                     .config("spark.sql.session.timeZone", "UTC").config("spark.sql.ansi.enabled", "true")
                     .config("spark.sql.timestampType", "TIMESTAMP_LTZ").getOrCreate())
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def datos(self, base=(10, 20, 30), comparado=(20, 40, 60), dias_base=None, dias_comparado=None, mes=1, **campos):
        filas = []
        for anio, valores, dias in ((2025, base, dias_base), (2026, comparado, dias_comparado)):
            dias = list(range(1, len(valores) + 1)) if dias is None else dias
            for i, (dia, valor) in enumerate(zip(dias, valores)):
                filas.append(lectura(f"Y{anio}-{i}", f"{anio}-{mes:02}-{dia:02}T00:00:00Z", str(valor), **campos))
        return self.spark.createDataFrame(filas, ESQUEMA_LECTURAS)

    def salida(self, df=None, **opciones):
        return s09(self.datos() if df is None else df, anio_base=2025, anio_comparacion=2026, **opciones)

    def test_enero_con_enero_resultados_conocidos(self):
        r = self.salida().first()
        self.assertEqual((r.mes, r.promedio_base, r.promedio_comparacion), (1, D(20), D(40)))
        self.assertEqual((r.variacion_absoluta, r.variacion_porcentual), (D(20), D(100)))
        self.assertEqual((r.cantidad_celdas_comunes, r.cantidad_lecturas_base, r.cantidad_lecturas_comparacion), (3, 3, 3))
        self.assertEqual(r.estado, "parcial")
        self.assertAlmostEqual(r.cobertura_coincidente_base, 3 / 744)

    def test_variaciones_positiva_negativa_cero_y_denominador_cero(self):
        for base, actual, delta, pct in ((2, 4, 2, D(100)), (4, 2, -2, D(-50)), (2, 2, 0, D(0)),
                                         (-2, -1, 1, D(-50)), (0, 3, 3, None)):
            with self.subTest(base=base, actual=actual):
                r = self.salida(self.datos((base,), (actual,))).first()
                self.assertEqual(r.variacion_absoluta, D(delta))
                self.assertEqual(r.variacion_porcentual, pct)

    def test_cobertura_desigual_usa_solo_celdas_comunes(self):
        r = self.salida(self.datos((10, 100, 30), (20, 60), dias_comparado=(1, 3))).first()
        self.assertEqual((r.promedio_base, r.promedio_comparacion), (D(20), D(40)))
        self.assertEqual((r.celdas_base, r.celdas_comparacion, r.cantidad_celdas_comunes), (3, 2, 2))
        self.assertEqual((r.lecturas_totales_base, r.cantidad_lecturas_base), (3, 2))
        self.assertEqual((r.dias_base, r.dias_comparacion, r.dias_comunes), (3, 2, 2))

    def test_igual_conteo_no_garantiza_cobertura_equivalente(self):
        r = self.salida(self.datos((1, 2), (3, 4), dias_base=(1, 2), dias_comparado=(3, 4))).first()
        self.assertEqual((r.lecturas_totales_base, r.lecturas_totales_comparacion), (2, 2))
        self.assertEqual(r.cantidad_celdas_comunes, 0)
        self.assertIsNone(r.promedio_base)
        self.assertIsNone(r.variacion_absoluta)
        self.assertFalse(r.comparable)
        self.assertEqual(r.estado, "sin_celdas_comunes")

    def test_mes_faltante_no_compara_enero_con_febrero(self):
        df = self.datos().withColumn("fecha_utc", F.when(F.year("fecha_utc") == 2026,
            F.timestamp_add("MONTH", F.lit(1), F.col("fecha_utc"))).otherwise(F.col("fecha_utc")))
        r = self.salida(df).collect()
        self.assertEqual([x.mes for x in r], [1, 2])
        self.assertEqual([x.estado for x in r], ["sin_anio_comparacion", "sin_anio_base"])
        self.assertTrue(all(x.promedio_base is None and x.promedio_comparacion is None for x in r))

    def test_anio_inexistente_y_entrada_vacia(self):
        r = self.salida(self.datos(comparado=())).first()
        self.assertEqual(r.estado, "sin_anio_comparacion")
        self.assertEqual(r.celdas_comparacion, 0)
        vacio = self.spark.createDataFrame([], ESQUEMA_LECTURAS)
        self.assertEqual(self.salida(vacio).collect(), [])
        self.assertEqual(self.salida(vacio).schema, self.salida().schema)
        self.assertEqual(s09(self.datos(), anio_base=2027, anio_comparacion=2028).collect(), [])

    def test_perfil_horario_alinea_dia_y_hora(self):
        df = self.datos()
        r = self.salida(df, perfil="hora").first()
        self.assertEqual((r.mes, r.hora, r.celdas_esperadas_base), (1, 0, 31))
        self.assertAlmostEqual(r.cobertura_coincidente_base, 3 / 31)
        desplazado = df.withColumn("fecha_utc", F.when(F.year("fecha_utc") == 2026,
            F.timestamp_add("HOUR", F.lit(1), F.col("fecha_utc"))).otherwise(F.col("fecha_utc")))
        r = self.salida(desplazado, perfil="hora").collect()
        self.assertEqual([x.hora for x in r], [0, 1])
        self.assertTrue(all(x.cantidad_celdas_comunes == 0 for x in r))

    def test_bisiesto_no_fuerza_pareja_para_29_febrero(self):
        df = self.spark.createDataFrame([
            lectura(1, "2024-02-28T00:00:00Z", "2"), lectura(2, "2024-02-29T00:00:00Z", "100"),
            lectura(3, "2025-02-28T00:00:00Z", "4"),
        ], ESQUEMA_LECTURAS)
        r = s09(df, anio_base=2024, anio_comparacion=2025).first()
        self.assertEqual((r.celdas_base, r.celdas_comparacion, r.cantidad_celdas_comunes), (2, 1, 1))
        self.assertEqual((r.celdas_esperadas_base, r.celdas_esperadas_comparacion), (696, 672))
        self.assertEqual((r.promedio_base, r.promedio_comparacion), (D(2), D(4)))

    def test_cobertura_completa_de_un_perfil_horario(self):
        df = self.datos(tuple(range(1, 32)), tuple(range(2, 33)))
        r = self.salida(df, perfil="hora").first()
        self.assertEqual(r.estado, "completa")
        self.assertEqual(r.cantidad_celdas_comunes, 31)
        self.assertEqual(r.cobertura_coincidente_base, 1.0)
        self.assertEqual(r.variacion_absoluta, D(1))

    def test_muestra_minima_de_celdas(self):
        r = self.salida(min_celdas=4).first()
        self.assertFalse(r.comparable)
        self.assertEqual(r.estado, "cobertura_insuficiente")
        self.assertIsNone(r.promedio_base)
        self.assertEqual(r.cantidad_celdas_comunes, 3)

    def test_separacion_de_zona_variable_unidad_fuente_tipo_y_naturaleza(self):
        df = self.datos()
        for nombre, valor in (("zona_id", "DEMO-Z2"), ("variable", "pm10"), ("unidad", "mg/m³"),
                              ("fuente", "SIMULACION B"), ("tipo_sensor", "otro"), ("sintetico", False)):
            otro = df.withColumn(nombre, F.when(F.year("fecha_utc") == 2026, F.lit(valor)).otherwise(F.col(nombre)))
            with self.subTest(nombre=nombre):
                r = self.salida(otro).collect()
                self.assertEqual(len(r), 2)
                self.assertTrue(all(x.cantidad_celdas_comunes == 0 and x.variacion_absoluta is None for x in r))

    def test_filtros_combinados_y_datos_sinteticos(self):
        df = self.datos().unionByName(self.datos(sintetico=False))
        self.assertEqual(len(self.salida(df).collect()), 2)
        r = self.salida(df, sintetico=True, zona_id="DEMO-Z1", variable="pm25", tipo_sensor="particulas").first()
        self.assertTrue(r.sintetico)
        self.assertEqual(r.cantidad_celdas_comunes, 3)
        self.assertEqual(self.salida(df, variable="NO-EXISTE").collect(), [])

    def test_duplicados_no_multiplican_pares_y_media_por_celda(self):
        df = self.datos((1, 3), (2, 6))
        extra = df.where((F.year("fecha_utc") == 2025) & (F.dayofmonth("fecha_utc") == 1))
        r = self.salida(df.unionByName(extra)).first()
        self.assertEqual((r.cantidad_celdas_comunes, r.cantidad_lecturas_base), (2, 3))
        self.assertEqual((r.promedio_base, r.promedio_comparacion), (D(2), D(4)))

    def test_particiones_y_orden_fisico(self):
        a = self.salida(self.datos().repartition(1)).collect()
        b = self.salida(self.datos().orderBy(F.desc("lectura_id")).repartition(3)).collect()
        self.assertEqual(a, b)

    def test_precision_decimal_y_esquema(self):
        r = self.salida(self.datos(("0.000001",), ("0.000003",)))
        self.assertEqual(r.schema["promedio_base"].dataType, T.DecimalType(26, 14))
        self.assertEqual(r.schema["variacion_absoluta"].dataType, T.DecimalType(27, 14))
        self.assertEqual(r.schema["variacion_porcentual"].dataType, T.DecimalType(38, 10))
        self.assertEqual(r.first().variacion_absoluta, D("0.000002"))

    def test_equivalencia_sql_sobre_celdas_comunes(self):
        df = self.datos((10, 100, 30), (20, 60), dias_comparado=(1, 3))
        df.createOrReplaceTempView("s09_control")
        try:
            sql = self.spark.sql("""
              WITH celdas AS (
                SELECT year(fecha_utc) anio, month(fecha_utc) mes, dayofmonth(fecha_utc) dia,
                       hour(fecha_utc) hora, AVG(valor) valor
                FROM s09_control GROUP BY year(fecha_utc),month(fecha_utc),dayofmonth(fecha_utc),hour(fecha_utc)
              ), pares AS (
                SELECT a.valor base,b.valor comparado FROM celdas a JOIN celdas b
                ON a.mes=b.mes AND a.dia=b.dia AND a.hora=b.hora WHERE a.anio=2025 AND b.anio=2026
              ) SELECT COUNT(*) n,AVG(base) base,AVG(comparado) comparado FROM pares
            """).first()
            api = self.salida(df).first()
            self.assertEqual((api.cantidad_celdas_comunes, api.promedio_base, api.promedio_comparacion),
                             (sql.n, sql.base, sql.comparado))
        finally:
            self.spark.catalog.dropTempView("s09_control")

    def test_parametros_invalidos(self):
        for a, b in ((2025, 2025), (2026, 2025), (True, 2026), (0, 2026), (2025, 10000), (2025.0, 2026)):
            with self.subTest(a=a, b=b), self.assertRaises(ValueError):
                s09(self.datos(), anio_base=a, anio_comparacion=b)
        for opciones in ({"perfil": "dia"}, {"perfil": []}, {"min_celdas": 0}, {"min_celdas": True}, {"sintetico": 1}):
            with self.subTest(opciones=opciones), self.assertRaises(ValueError):
                self.salida(**opciones)

    def test_nulos_y_esquema_rechazados_antes_de_filtros(self):
        with self.assertRaises(ValueError):
            self.salida(self.datos().drop("sensor_id"))
        with self.assertRaises(ValueError):
            self.salida(self.datos().withColumn("valor", F.lit(None).cast("decimal(18,6)")), variable="NO-EXISTE")

    def test_cli_exige_anos_y_rechaza_opciones_de_otras_consultas(self):
        for opciones in (("--consulta", "S09"), ("--consulta", "S09", "--desde", "2025-01-01T00:00:00Z"),
                         ("--consulta", "S07", "--granularidad", "dia"),
                         ("--consulta", "S06", "--umbral-z", "3"),
                         ("--consulta", "S04", "--anio-base", "2025")):
            with self.subTest(opciones=opciones), patch("sys.argv", ["cli", "--entrada", "no-leer", "--formato", "jsonl", *opciones]):
                with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as exc:
                    main()
                self.assertEqual(exc.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
