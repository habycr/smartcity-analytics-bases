"""Z-score con medias/desviaciones matemáticas conocidas; todo es sintético."""
import math
import statistics
import unittest
from decimal import Decimal as D

from pyspark.sql import SparkSession, functions as F, types as T

from spark.contrato import ESQUEMA_LECTURAS
from spark.consultas.S07 import detectar_anomalias as s07
from spark.pruebas.test_s03 import lectura


class AnomaliasTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-S07")
                     .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
                     .config("spark.sql.session.timeZone", "UTC").config("spark.sql.ansi.enabled", "true")
                     .config("spark.sql.timestampType", "TIMESTAMP_LTZ").getOrCreate())
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def datos(self, valores=(-1, 0, 1), **campos):
        return self.spark.createDataFrame([lectura(f"Z{i:02}", f"2025-01-{i:02}T00:00:00Z", str(v), **campos)
                                          for i, v in enumerate(valores, 1)], ESQUEMA_LECTURAS)

    def filas(self, df=None, **opciones):
        return s07(self.datos() if df is None else df, **opciones).collect()

    def test_media_desviacion_muestral_y_z_conocidos(self):
        r = self.filas()
        self.assertEqual([x.media_grupo for x in r], [D(0)] * 3)
        self.assertEqual([x.desviacion_estandar for x in r], [1.0] * 3)
        self.assertEqual([x.z_score for x in r], [-1.0, 0.0, 1.0])
        self.assertEqual([x.es_anomalia for x in r], [False] * 3)

    def test_umbral_exacto_inclusivo_y_cercano(self):
        self.assertEqual([x.es_anomalia for x in self.filas(umbral_z=1)], [True, False, True])
        self.assertEqual([x.es_anomalia for x in self.filas(umbral_z=1.0000001)], [False] * 3)
        self.assertEqual([x.es_anomalia for x in self.filas(umbral_z=0.9999999)], [True, False, True])

    def test_grupo_constante_no_clasifica(self):
        r = self.filas(self.datos((5, 5, 5)))
        self.assertTrue(all(x.estado == "grupo_constante" and x.z_score is None and x.es_anomalia is None for x in r))
        self.assertTrue(all(x.desviacion_estandar == 0 for x in r))

    def test_muestra_insuficiente_y_minimo_configurable(self):
        for valores in ((1,), (1, 3)):
            with self.subTest(valores=valores):
                r = self.filas(self.datos(valores))
                self.assertTrue(all(x.estado == "muestra_insuficiente" and x.es_anomalia is None for x in r))
        r = self.filas(self.datos((1, 3)), min_observaciones=2)
        self.assertAlmostEqual(r[0].desviacion_estandar, math.sqrt(2))
        self.assertAlmostEqual(r[0].z_score, -1 / math.sqrt(2))

    def test_atipico_claro_umbral_predeterminado(self):
        r = self.filas(self.datos((0,) * 10 + (100,)))
        self.assertEqual(sum(x.es_anomalia is True for x in r), 1)
        self.assertTrue(r[-1].es_anomalia)
        self.assertAlmostEqual(r[-1].z_score, 10 / math.sqrt(11), places=9)
        self.assertAlmostEqual(r[-1].desviacion_estandar, 100 / math.sqrt(11), places=9)

    def test_negativos_con_control_independiente(self):
        valores = (-100,) + (-2,) * 10
        r = self.filas(self.datos(valores))
        media, desviacion = statistics.mean(valores), statistics.stdev(valores)
        self.assertTrue(r[0].es_anomalia)
        self.assertAlmostEqual(r[0].z_score, (valores[0] - media) / desviacion, places=9)

    def test_no_mezcla_sensores_variables_unidades_fuentes_o_naturaleza(self):
        base = self.datos()
        for nombre, valor in (("sensor_id", "DEMO-OTRO"), ("variable", "pm10"), ("unidad", "mg/m³"),
                              ("zona_id", "DEMO-Z2"), ("tipo_sensor", "otro"),
                              ("fuente", "SIMULACION B"), ("sintetico", False)):
            with self.subTest(nombre=nombre):
                r = self.filas(base.unionByName(base.withColumn(nombre, F.lit(valor))))
                self.assertEqual(len(r), 6)
                self.assertTrue(all(x.cantidad_observaciones == 3 for x in r))
                self.assertEqual(sorted(x.z_score for x in r), [-1, -1, 0, 0, 1, 1])

    def test_filtros_temporales_exclusivos_y_offsets(self):
        df = self.datos((-1, 0, 1, 99))
        r = self.filas(df, desde="2024-12-31T18:00:00-06:00", hasta="2025-01-04T00:00:00Z",
                       zona_id="DEMO-Z1", variable="pm25", tipo_sensor="particulas", sintetico=True)
        self.assertEqual([x.z_score for x in r], [-1, 0, 1])
        self.assertEqual(self.filas(df, sintetico=False), [])
        self.assertEqual(self.filas(df, zona_id="NO-EXISTE"), [])

    def test_duplicados_conservados_y_contabilizados(self):
        df = self.datos()
        df = df.unionByName(df.where(F.col("valor") == -1))
        r = self.filas(df)
        self.assertEqual(len(r), 4)
        self.assertEqual(sum(x.lectura_id == "muestra:DEMO-S03-Z01" for x in r), 2)
        esperado = statistics.stdev((-1, -1, 0, 1))
        self.assertTrue(all(x.cantidad_observaciones == 4 and x.media_grupo == D("-0.25") for x in r))
        self.assertAlmostEqual(r[0].desviacion_estandar, esperado)

    def test_precision_a_gran_magnitud_y_valor_original_decimal(self):
        valores = ("999999999999.000001", "999999999999.000002", "999999999999.000003")
        r = self.filas(self.datos(valores))
        self.assertEqual([x.valor for x in r], [D(x) for x in valores])
        self.assertAlmostEqual(r[0].desviacion_estandar, 0.000001, places=15)
        self.assertAlmostEqual(r[0].z_score, -1)

    def test_particiones_y_orden_fisico(self):
        a = self.filas(self.datos().repartition(1))
        b = self.filas(self.datos().orderBy(F.desc("lectura_id")).repartition(3))
        self.assertEqual([x.lectura_id for x in a], [x.lectura_id for x in b])
        for x, y in zip(a, b):
            self.assertAlmostEqual(x.z_score, y.z_score, places=12)
            self.assertEqual(x.es_anomalia, y.es_anomalia)

    def test_vacio_y_tipos_de_salida(self):
        vacio = self.spark.createDataFrame([], ESQUEMA_LECTURAS)
        r = s07(vacio)
        self.assertEqual(r.collect(), [])
        self.assertEqual(r.schema, s07(self.datos()).schema)
        self.assertEqual(r.schema["valor"].dataType, T.DecimalType(18, 6))
        self.assertEqual(r.schema["media_grupo"].dataType, T.DecimalType(22, 10))
        self.assertEqual(r.schema["z_score"].dataType, T.DoubleType())
        self.assertEqual(r.schema["es_anomalia"].dataType, T.BooleanType())

    def test_parametros_invalidos(self):
        for opciones in ({"umbral_z": 0}, {"umbral_z": -1}, {"umbral_z": True}, {"umbral_z": "3"},
                         {"umbral_z": float("nan")}, {"umbral_z": float("inf")},
                         {"min_observaciones": 1}, {"min_observaciones": True},
                         {"desde": "2025-01-01"}, {"desde": "2025-01-03T00:00:00Z", "hasta": "2025-01-01T00:00:00Z"},
                         {"sintetico": 0}, {"variable": " "}):
            with self.subTest(opciones=opciones), self.assertRaises(ValueError):
                s07(self.datos(), **opciones)

    def test_integridad_de_entrada_completa(self):
        for campo in ESQUEMA_LECTURAS:
            with self.subTest(campo=campo.name), self.assertRaises(ValueError):
                s07(self.datos().drop(campo.name))
        with self.assertRaises(ValueError):
            s07(self.datos().withColumn("valor", F.lit(None).cast("decimal(18,6)")), zona_id="NO-EXISTE")
        with self.assertRaises(ValueError):
            s07(self.datos().withColumn("valor", F.col("valor").cast("double")))


if __name__ == "__main__":
    unittest.main()
