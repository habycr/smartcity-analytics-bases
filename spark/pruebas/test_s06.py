"""S06: expectativas aritméticas y de cobertura calendario independientes."""
import unittest
from decimal import Decimal as D

from pyspark.sql import SparkSession, functions as F, types as T

from spark.contrato import ESQUEMA_LECTURAS
from spark.consultas.S06 import tendencias_temporales as s06
from spark.pruebas.test_s03 import lectura


class TendenciasTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-S06")
                     .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
                     .config("spark.sql.session.timeZone", "UTC").config("spark.sql.ansi.enabled", "true")
                     .config("spark.sql.timestampType", "TIMESTAMP_LTZ").getOrCreate())
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def datos(self, valores=(1, 2, 3), fechas=None, **campos):
        fechas = fechas or [f"2025-01-{i:02}T00:00:00Z" for i in range(1, len(valores) + 1)]
        return self.spark.createDataFrame([lectura(i, f, str(v), **campos)
                                          for i, (v, f) in enumerate(zip(valores, fechas))], ESQUEMA_LECTURAS)

    def filas(self, df=None, **opciones):
        return s06(self.datos() if df is None else df, **opciones).collect()

    def test_creciente_y_ventana_conocida(self):
        r = self.filas()
        self.assertEqual([x.variacion_absoluta for x in r], [None, D(1), D(1)])
        self.assertEqual([x.variacion_porcentual for x in r], [None, D(100), D(50)])
        self.assertEqual([x.promedio_movil for x in r], [None, None, D(2)])
        self.assertEqual(r[-1].cantidad_lecturas_ventana, 3)

    def test_decreciente(self):
        r = self.filas(self.datos((3, 2, 1)))
        self.assertEqual([x.variacion_absoluta for x in r], [None, D(-1), D(-1)])
        self.assertEqual(r[1].variacion_porcentual, D("-33.3333333333"))
        self.assertEqual(r[2].variacion_porcentual, D(-50))

    def test_constante(self):
        r = self.filas(self.datos((5, 5, 5)))
        self.assertEqual((r[2].variacion_absoluta, r[2].variacion_porcentual, r[2].promedio_movil), (D(0), D(0), D(5)))

    def test_primera_observacion(self):
        r = self.filas()[0]
        self.assertIsNone(r.valor_anterior)
        self.assertIsNone(r.periodo_anterior)
        self.assertIsNone(r.periodos_consecutivos)
        self.assertIsNone(r.variacion_porcentual)

    def test_huecos_no_son_periodos_consecutivos(self):
        fechas = [f"2025-01-{i:02}T00:00:00Z" for i in (1, 3, 4, 5)]
        r = self.filas(self.datos((1, 3, 4, 5), fechas))
        self.assertFalse(r[1].periodos_consecutivos)
        self.assertIsNone(r[1].variacion_absoluta)
        self.assertEqual(r[2].periodos_ventana, 3)
        self.assertFalse(r[2].ventana_completa)
        self.assertIsNone(r[2].promedio_movil)
        self.assertTrue(r[3].ventana_completa)
        self.assertEqual(r[3].promedio_movil, D(4))
        self.assertEqual(r[3].periodos_observados, 4)

    def test_denominador_cero(self):
        r = self.filas(self.datos((0, 1)))[1]
        self.assertEqual(r.variacion_absoluta, D(1))
        self.assertIsNone(r.variacion_porcentual)

    def test_negativos_denominador_con_signo(self):
        r = self.filas(self.datos((-2, -1, 0)))
        self.assertEqual([x.variacion_porcentual for x in r], [None, D(-50), D(-100)])

    def test_granularidad_mes_cruce_ano(self):
        r = self.filas(self.datos(fechas=["2024-12-31T00:00:00Z", "2025-01-02T00:00:00Z", "2025-02-28T00:00:00Z"]), granularidad="mes")
        self.assertEqual([x.periodos_consecutivos for x in r], [None, True, True])
        self.assertEqual(r[2].promedio_movil, D(2))

    def test_granularidad_hora_cruce_dia(self):
        r = self.filas(self.datos(fechas=["2024-12-31T23:59:59.999999Z", "2025-01-01T00:00:00Z", "2025-01-01T01:00:00Z"]), granularidad="hora")
        self.assertEqual([x.periodos_consecutivos for x in r], [None, True, True])
        self.assertEqual(r[2].promedio_movil, D(2))

    def test_longitudes_uno_dos_y_cuatro(self):
        for longitud, esperado in ((1, D(3)), (2, D("2.5")), (4, None)):
            with self.subTest(longitud=longitud):
                self.assertEqual(self.filas(ventana_periodos=longitud)[-1].promedio_movil, esperado)

    def test_media_movil_no_pondera_por_lecturas(self):
        df = self.spark.createDataFrame([
            lectura(1, "2025-01-01T00:00:00Z", "0"), lectura(2, "2025-01-01T12:00:00Z", "6"),
            lectura(3, "2025-01-02T00:00:00Z", "9"),
        ], ESQUEMA_LECTURAS)
        r = self.filas(df, ventana_periodos=2)[1]
        self.assertEqual(r.promedio_movil, D(6))
        self.assertEqual(r.cantidad_lecturas_ventana, 3)

    def test_separacion_de_todas_las_dimensiones(self):
        base = self.datos()
        for nombre, valor in (("zona_id", "OTRA"), ("variable", "pm10"), ("unidad", "mg/m³"),
                              ("fuente", "SIMULACION OTRA"), ("tipo_sensor", "otro"), ("sintetico", False)):
            with self.subTest(nombre=nombre):
                df = base.unionByName(base.withColumn(nombre, F.lit(valor)))
                r = self.filas(df)
                self.assertEqual(len(r), 6)
                self.assertEqual(sum(x.promedio_movil == D(2) for x in r), 2)

    def test_filtros_y_offsets_no_usan_historia_externa(self):
        r = self.filas(desde="2025-01-01T18:00:00-06:00", hasta="2025-01-04T00:00:00Z",
                       zona_id="DEMO-Z1", variable="pm25", tipo_sensor="particulas", sintetico=True)
        self.assertEqual(len(r), 2)
        self.assertIsNone(r[0].valor_anterior)
        self.assertIsNone(r[-1].promedio_movil)
        self.assertEqual(self.filas(variable="NO-EXISTE"), [])

    def test_duplicados_se_cuentan_en_media_periodica(self):
        df = self.datos((1, 2, 3))
        df = df.unionByName(df.where(F.dayofmonth("fecha_utc") == 1))
        r = self.filas(df)
        self.assertEqual(r[0].cantidad_lecturas, 2)
        self.assertEqual(r[2].cantidad_lecturas_ventana, 4)
        self.assertEqual(r[2].promedio_movil, D(2))

    def test_vacio_esquema_y_precision(self):
        vacio = self.spark.createDataFrame([], ESQUEMA_LECTURAS)
        salida = s06(vacio)
        self.assertEqual(salida.collect(), [])
        self.assertEqual(salida.schema, s06(self.datos()).schema)
        self.assertEqual(salida.schema["valor_promedio"].dataType, T.DecimalType(22, 10))
        self.assertEqual(salida.schema["promedio_movil"].dataType, T.DecimalType(26, 14))
        self.assertEqual(salida.schema["variacion_porcentual"].dataType, T.DecimalType(38, 10))

    def test_particiones_y_orden(self):
        a = self.filas(self.datos().repartition(1))
        b = self.filas(self.datos().orderBy(F.desc("lectura_id")).repartition(3))
        self.assertEqual(a, b)

    def test_parametros_e_integridad(self):
        for opciones in ({"ventana_periodos": 0}, {"ventana_periodos": True}, {"ventana_periodos": 1.5},
                         {"granularidad": "ano"}, {"desde": "2025-01-01"}, {"sintetico": 0}):
            with self.subTest(opciones=opciones), self.assertRaises(ValueError):
                self.filas(**opciones)
        with self.assertRaises(ValueError):
            s06(self.datos().drop("valor"))
        with self.assertRaises(ValueError):
            s06(self.datos().withColumn("fecha_utc", F.lit(None).cast("timestamp")))


if __name__ == "__main__":
    unittest.main()
