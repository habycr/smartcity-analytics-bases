"""S04: controles matemáticos sobre observaciones pequeñas inventadas."""
import io
import math
import unittest
from contextlib import redirect_stderr
from unittest.mock import patch

from pyspark.sql import SparkSession, functions as F

from spark.cli import main
from spark.contrato import ESQUEMA_LECTURAS
from spark.consultas.S04 import correlacion_variables as s04
from spark.pruebas.test_s03 import lectura


class CorrelacionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-S04")
                     .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
                     .config("spark.sql.session.timeZone", "UTC").config("spark.sql.ansi.enabled", "true")
                     .config("spark.sql.timestampType", "TIMESTAMP_LTZ").getOrCreate())
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def datos(self, xs=(1, 2, 3), ys=(2, 4, 6), **campos):
        filas = []
        for variable, valores in (("pm25", xs), ("pm10", ys)):
            for i, valor in enumerate(valores, 1):
                if valor is not None:
                    filas.append(lectura(f"{variable}-{i}", f"2025-01-{i:02}T00:00:00Z", str(valor),
                                         variable=variable, **campos))
        return self.spark.createDataFrame(filas, ESQUEMA_LECTURAS)

    def salida(self, df=None, **opciones):
        return s04(self.datos() if df is None else df, variable_x="pm25", variable_y="pm10", **opciones)

    def test_positiva_perfecta(self):
        r = self.salida().first()
        self.assertEqual(r.cantidad_pares, 3)
        self.assertAlmostEqual(r.correlacion_pearson, 1)
        self.assertEqual(r.estado, "calculada")

    def test_negativa_perfecta(self):
        self.assertAlmostEqual(self.salida(self.datos(ys=(6, 4, 2))).first().correlacion_pearson, -1)

    def test_cero_con_expectativa_matematica(self):
        self.assertAlmostEqual(self.salida(self.datos(xs=(-1, 0, 1), ys=(1, 0, 1))).first().correlacion_pearson, 0)

    def test_constantes_no_se_sustituyen_por_cero(self):
        for xs, ys in (((1, 1, 1), (1, 2, 3)), ((1, 2, 3), (5, 5, 5))):
            with self.subTest(xs=xs, ys=ys):
                r = self.salida(self.datos(xs, ys)).first()
                self.assertEqual(r.estado, "serie_constante")
                self.assertIsNone(r.correlacion_pearson)

    def test_muestra_minima_configurable(self):
        df = self.datos((1, 2), (2, 4))
        r = self.salida(df).first()
        self.assertEqual((r.cantidad_pares, r.estado), (2, "muestra_insuficiente"))
        self.assertIsNone(r.correlacion_pearson)
        self.assertAlmostEqual(self.salida(df, min_pares=2).first().correlacion_pearson, 1)

    def test_sin_coincidencias_temporales(self):
        r = self.salida(self.datos((1, None, 3), (None, 4, None))).first()
        self.assertEqual((r.periodos_x, r.periodos_y, r.cantidad_pares), (2, 1, 0))
        self.assertEqual(r.estado, "sin_pares")
        self.assertIsNone(r.correlacion_pearson)

    def test_excluye_pares_incompletos(self):
        r = self.salida(self.datos((1, 2, 3, 4), (2, None, 6, 8))).first()
        self.assertEqual((r.periodos_x, r.periodos_y, r.cantidad_pares), (4, 3, 3))
        self.assertAlmostEqual(r.correlacion_pearson, 1)

    def test_zonas_y_fuentes_distintas_no_se_emparejan(self):
        for nombre in ("zona_id", "fuente"):
            df = self.datos().withColumn(nombre, F.when(F.col("variable") == "pm10", "OTRA").otherwise(F.col(nombre)))
            with self.subTest(nombre=nombre):
                resultados = self.salida(df).collect()
                self.assertEqual(len(resultados), 2)
                self.assertTrue(all(r.cantidad_pares == 0 and r.correlacion_pearson is None for r in resultados))

    def test_unidades_propias_y_ambiguedad_rechazada(self):
        df = self.datos().withColumn("unidad", F.when(F.col("variable") == "pm10", "otra_unidad").otherwise(F.col("unidad")))
        r = self.salida(df).first()
        self.assertEqual((r.unidad_x, r.unidad_y), ("µg/m³", "otra_unidad"))
        ambiguo = df.unionByName(df.where(F.col("variable") == "pm25").withColumn("unidad", F.lit("mg/m³")))
        with self.assertRaisesRegex(ValueError, "Serie ambigua"):
            self.salida(ambiguo)
        self.assertAlmostEqual(self.salida(ambiguo, unidad_x="µg/m³").first().correlacion_pearson, 1)

    def test_tipo_ambiguo_requiere_selector(self):
        df = self.datos()
        df = df.unionByName(df.where(F.col("variable") == "pm25").withColumn("tipo_sensor", F.lit("otro")))
        with self.assertRaisesRegex(ValueError, "Serie ambigua"):
            self.salida(df)
        self.assertEqual(self.salida(df, tipo_sensor_x="particulas").first().cantidad_pares, 3)

    def test_variables_ausentes_y_vacio_estable(self):
        df = self.datos(xs=())
        r = self.salida(df).first()
        self.assertEqual(r.estado, "variable_ausente")
        self.assertEqual(r.cantidad_pares, 0)
        vacio = self.spark.createDataFrame([], ESQUEMA_LECTURAS)
        self.assertEqual(self.salida(vacio).collect(), [])
        self.assertEqual(self.salida(vacio).schema, self.salida(df).schema)

    def test_naturaleza_separada_y_filtros(self):
        # La etiqueta False es solo un escenario artificial; todas las filas son inventadas.
        df = self.datos().unionByName(self.datos(sintetico=False))
        self.assertEqual(len(self.salida(df).collect()), 2)
        self.assertEqual(len(self.salida(df, sintetico=False).collect()), 1)
        r = self.salida(df, sintetico=True, zona_id="DEMO-Z1", desde="2024-12-31T18:00:00-06:00",
                        hasta="2025-01-03T00:00:00Z", min_pares=2).first()
        self.assertEqual(r.cantidad_pares, 2)
        self.assertAlmostEqual(r.correlacion_pearson, 1)

    def test_empates_y_duplicados_no_multiplican_join(self):
        df = self.datos()
        df = df.unionByName(df.where(F.col("variable") == "pm25"))
        df = df.unionByName(df.where(F.col("variable") == "pm10"))
        r = self.salida(df).first()
        self.assertEqual((r.cantidad_pares, r.cantidad_lecturas_x, r.cantidad_lecturas_y), (3, 6, 6))
        self.assertAlmostEqual(r.correlacion_pearson, 1)

    def test_media_previa_pondera_filas_y_no_crea_pares_extra(self):
        df = self.datos()
        extra = df.where((F.col("variable") == "pm25") & (F.dayofmonth("fecha_utc") == 1)).withColumn("valor", F.lit(3).cast("decimal(18,6)"))
        r = self.salida(df.unionByName(extra)).first()
        self.assertEqual(r.cantidad_pares, 3)
        self.assertAlmostEqual(r.correlacion_pearson, math.sqrt(3) / 2)

    def test_precision_gran_magnitud_centrada(self):
        df = self.datos(xs=("999999999999.000001", "999999999999.000002", "999999999999.000003"))
        self.assertAlmostEqual(self.salida(df).first().correlacion_pearson, 1)

    def test_particiones_y_orden_fisico(self):
        a = self.salida(self.datos().repartition(1)).first()
        b = self.salida(self.datos().orderBy(F.desc("lectura_id")).repartition(3)).first()
        self.assertEqual(a.cantidad_pares, b.cantidad_pares)
        self.assertAlmostEqual(a.correlacion_pearson, b.correlacion_pearson, places=12)

    def test_equivalencia_sql_independiente(self):
        self.datos().createOrReplaceTempView("s04_control")
        try:
            esperado = self.spark.sql("""
                WITH medias AS (
                  SELECT date_trunc('DAY', fecha_utc) p, variable, AVG(valor) v
                  FROM s04_control GROUP BY date_trunc('DAY', fecha_utc), variable
                ), pares AS (
                  SELECT x.p, x.v x, y.v y FROM medias x JOIN medias y ON x.p=y.p
                  WHERE x.variable='pm25' AND y.variable='pm10'
                ) SELECT COUNT(*) n, CORR(x,y) r FROM pares
            """).first()
            real = self.salida().first()
            self.assertEqual(real.cantidad_pares, esperado.n)
            self.assertAlmostEqual(real.correlacion_pearson, esperado.r)
        finally:
            self.spark.catalog.dropTempView("s04_control")

    def test_granularidades_y_cobertura(self):
        for granularidad, pares in (("hora", 3), ("dia", 3), ("mes", 1)):
            with self.subTest(granularidad=granularidad):
                r = self.salida(granularidad=granularidad).first()
                self.assertEqual(r.cantidad_pares, pares)
                self.assertEqual(r.granularidad, granularidad)

    def test_parametros_y_entrada_invalidos(self):
        for opciones in ({"min_pares": True}, {"min_pares": 1}, {"granularidad": "ano"},
                         {"unidad_x": " "}, {"desde": "2025-01-01"}, {"sintetico": 0}):
            with self.subTest(opciones=opciones), self.assertRaises(ValueError):
                self.salida(**opciones)
        for x, y in (("pm25", "pm25"), (None, "pm10"), (" ", "pm10")):
            with self.subTest(x=x, y=y), self.assertRaises(ValueError):
                s04(self.datos(), variable_x=x, variable_y=y)
        for df in (self.datos().drop("valor"), self.datos().withColumn("valor", F.lit(None).cast("decimal(18,6)"))):
            with self.assertRaises(ValueError):
                self.salida(df)

    def test_cli_rechaza_argumentos_inaplicables_y_faltantes(self):
        for opciones in (("--consulta", "S04"), ("--consulta", "S03", "--min-pares", "3"),
                         ("--consulta", "S06", "--variable-x", "pm25")):
            with self.subTest(opciones=opciones), patch("sys.argv", ["cli", "--entrada", "no-leer", "--formato", "jsonl", *opciones]):
                with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as exc:
                    main()
                self.assertEqual(exc.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
