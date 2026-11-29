"""S03 con Spark real: fixtures pequeños inventados, sin servicios externos.

Los casos con sintetico=False simulan etiquetas para probar filtros y grupos;
no son observaciones reales. collect() solo recoge estos resultados acotados.
"""

import io
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import SparkSession, functions as F, types as T

from spark.cli import main
from spark.contrato import ESQUEMA_LECTURAS
from spark.consultas.S01 import sensores_mas_informacion
from spark.consultas.S03 import evolucion_temporal as s03
from spark.entrada import leer_lecturas


def lectura(numero, fecha, valor, **campos):
    """Construye UNA observación artificial con esquema explícito."""
    return {
        "lectura_id": f"muestra:DEMO-S03-{numero}",
        "sensor_id": "DEMO-S03-A", "zona_id": "DEMO-Z1",
        "tipo_sensor": "particulas", "variable": "pm25", "unidad": "µg/m³",
        "valor": Decimal(valor),
        "fecha_utc": datetime.fromisoformat(fecha.replace("Z", "+00:00")),
        "fuente": "SIMULACION S03 A", "sintetico": True,
        **campos,
    }


def esperado(periodo, cantidad, promedio, minimo, maximo, **dimensiones):
    return {
        "periodo_inicio": periodo, "zona_id": "DEMO-Z1", "tipo_sensor": "particulas",
        "variable": "pm25", "unidad": "µg/m³", "fuente": "SIMULACION S03 A", "sintetico": True,
        "cantidad_lecturas": cantidad, "valor_promedio": Decimal(promedio),
        "valor_minimo": Decimal(minimo), "valor_maximo": Decimal(maximo), **dimensiones,
    }


class EvolucionTemporalTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sesion = (SparkSession.builder.master("local[2]").appName("pruebas-S03")
                      .config("spark.ui.enabled", "false")
                      .config("spark.sql.shuffle.partitions", "2")
                      .config("spark.sql.session.timeZone", "UTC")
                      .config("spark.sql.timestampType", "TIMESTAMP_LTZ")
                      .config("spark.sql.ansi.enabled", "true").getOrCreate())
        cls.addClassCleanup(cls.sesion.stop)
        cls.sesion.sparkContext.setLogLevel("ERROR")
        cls.df = cls.sesion.createDataFrame([
            lectura("T01", "2024-12-31T23:59:59.999999Z", "-2.000000"),
            lectura("T02", "2025-01-01T00:00:00Z", "1.000001"),
            lectura("T03", "2025-01-01T00:59:59.999999Z", "3.000003", sensor_id="DEMO-S03-B"),
            lectura("T04", "2025-01-01T01:00:00Z", "5.000005"),
            lectura("T05", "2025-01-02T00:00:00Z", "7.000007"),
            lectura("T06", "2025-01-31T23:59:59.999999Z", "9.000009"),
            lectura("T07", "2025-02-01T00:00:00Z", "11.000011"),
            lectura("T08", "2026-01-01T00:00:00Z", "13.000013"),
        ], ESQUEMA_LECTURAS).cache()
        cls.addClassCleanup(cls.df.unpersist)
        cls.df.count()
        fecha = "2025-01-01T00:00:00Z"
        cls.dimensiones = cls.sesion.createDataFrame([
            lectura("D01", fecha, "2"),
            lectura("D02", fecha, "10", variable="pm10"),
            lectura("D03", fecha, "20", unidad="mg/m³"),
            lectura("D04", fecha, "30", fuente="SIMULACION S03 B"),
            lectura("D05", fecha, "40", sintetico=False),
            lectura("D06", fecha, "50", tipo_sensor="instrumento_alterno"),
            lectura("D07", fecha, "60", zona_id="DEMO-Z2"),
        ], ESQUEMA_LECTURAS).cache()
        cls.addClassCleanup(cls.dimensiones.unpersist)
        cls.dimensiones.count()

    def resultado(self, df=None, **parametros):
        salida = s03(self.df if df is None else df, **parametros)
        # Formatear en Spark respeta UTC aunque la zona del proceso Python sea otra.
        return [r.asDict() for r in salida.withColumn(
            "periodo_inicio", F.date_format("periodo_inicio", "yyyy-MM-dd'T'HH:mm:ss'Z'")
        ).collect()]

    def test_hora_dos_lecturas_y_limites_de_periodo(self):
        self.assertEqual(self.resultado(granularidad="hora"), [
            esperado("2024-12-31T23:00:00Z", 1, "-2", "-2", "-2"),
            esperado("2025-01-01T00:00:00Z", 2, "2.000002", "1.000001", "3.000003"),
            esperado("2025-01-01T01:00:00Z", 1, "5.000005", "5.000005", "5.000005"),
            esperado("2025-01-02T00:00:00Z", 1, "7.000007", "7.000007", "7.000007"),
            esperado("2025-01-31T23:00:00Z", 1, "9.000009", "9.000009", "9.000009"),
            esperado("2025-02-01T00:00:00Z", 1, "11.000011", "11.000011", "11.000011"),
            esperado("2026-01-01T00:00:00Z", 1, "13.000013", "13.000013", "13.000013"),
        ])

    def test_dia_promedio_por_lectura_entre_sensores(self):
        self.assertEqual(self.resultado(), [
            esperado("2024-12-31T00:00:00Z", 1, "-2", "-2", "-2"),
            esperado("2025-01-01T00:00:00Z", 3, "3.000003", "1.000001", "5.000005"),
            esperado("2025-01-02T00:00:00Z", 1, "7.000007", "7.000007", "7.000007"),
            esperado("2025-01-31T00:00:00Z", 1, "9.000009", "9.000009", "9.000009"),
            esperado("2025-02-01T00:00:00Z", 1, "11.000011", "11.000011", "11.000011"),
            esperado("2026-01-01T00:00:00Z", 1, "13.000013", "13.000013", "13.000013"),
        ])

    def test_mes_cruces_de_mes_y_ano(self):
        self.assertEqual(self.resultado(granularidad="mes"), [
            esperado("2024-12-01T00:00:00Z", 1, "-2", "-2", "-2"),
            esperado("2025-01-01T00:00:00Z", 5, "5.000005", "1.000001", "9.000009"),
            esperado("2025-02-01T00:00:00Z", 1, "11.000011", "11.000011", "11.000011"),
            esperado("2026-01-01T00:00:00Z", 1, "13.000013", "13.000013", "13.000013"),
        ])

    def test_inicio_inclusivo_fin_exclusivo_y_microsegundos(self):
        self.assertEqual(self.resultado(
            granularidad="hora", desde="2025-01-01T00:00:00Z", hasta="2025-01-01T01:00:00Z"
        ), [esperado("2025-01-01T00:00:00Z", 2, "2.000002", "1.000001", "3.000003")])
        self.assertEqual(self.resultado(
            desde="2024-12-31T23:59:59.999999Z", hasta="2025-01-01T00:00:00.000001Z"
        ), [
            esperado("2024-12-31T00:00:00Z", 1, "-2", "-2", "-2"),
            esperado("2025-01-01T00:00:00Z", 1, "1.000001", "1.000001", "1.000001"),
        ])

    def test_limites_independientes(self):
        self.assertEqual(self.resultado(hasta="2025-01-01T00:00:00Z"),
                         [esperado("2024-12-31T00:00:00Z", 1, "-2", "-2", "-2")])
        self.assertEqual(self.resultado(desde="2026-01-01T00:00:00Z"),
                         [esperado("2026-01-01T00:00:00Z", 1, "13.000013", "13.000013", "13.000013")])

    def test_offsets_y_datetime_con_zona_equivalentes(self):
        referencia = self.resultado(desde="2025-01-01T00:00:00Z", hasta="2025-01-02T00:00:00Z")
        self.assertEqual(self.resultado(desde="2024-12-31T18:00:00-06:00",
                                        hasta="2025-01-02T03:00:00+03:00"), referencia)
        self.assertEqual(self.resultado(desde=datetime(2025, 1, 1, tzinfo=timezone.utc),
                                        hasta=datetime(2025, 1, 2, tzinfo=timezone.utc)), referencia)

    def test_periodo_parcial_conserva_inicio_calendario(self):
        self.assertEqual(self.resultado(granularidad="hora", desde="2025-01-01T00:30:00Z",
                                        hasta="2025-01-01T01:00:00Z"),
                         [esperado("2025-01-01T00:00:00Z", 1, "3.000003", "3.000003", "3.000003")])

    def test_filtro_zona(self):
        self.assertEqual(self.resultado(self.dimensiones, zona_id="DEMO-Z2"),
                         [esperado("2025-01-01T00:00:00Z", 1, "60", "60", "60", zona_id="DEMO-Z2")])

    def test_filtro_variable(self):
        self.assertEqual(self.resultado(self.dimensiones, variable="pm10"),
                         [esperado("2025-01-01T00:00:00Z", 1, "10", "10", "10", variable="pm10")])

    def test_filtro_tipo_sensor(self):
        self.assertEqual(self.resultado(self.dimensiones, tipo_sensor="instrumento_alterno"),
                         [esperado("2025-01-01T00:00:00Z", 1, "50", "50", "50",
                                   tipo_sensor="instrumento_alterno")])

    def test_filtros_reales_sinteticos_y_todos(self):
        reales = self.resultado(self.dimensiones, sintetico=False)
        self.assertEqual(reales, [esperado("2025-01-01T00:00:00Z", 1, "40", "40", "40", sintetico=False)])
        sinteticos = self.resultado(self.dimensiones, sintetico=True)
        self.assertEqual(len(sinteticos), 6)
        self.assertTrue(all(r["sintetico"] for r in sinteticos))
        self.assertEqual(len(self.resultado(self.dimensiones)), 7)

    def test_filtros_combinados(self):
        self.assertEqual(self.resultado(
            self.dimensiones, granularidad="mes", desde="2025-01-01T00:00:00Z",
            hasta="2025-02-01T00:00:00Z", zona_id="DEMO-Z1", variable="pm10",
            tipo_sensor="particulas", sintetico=True,
        ), [esperado("2025-01-01T00:00:00Z", 1, "10", "10", "10", variable="pm10")])

    def test_filtros_sin_coincidencias_y_periodos_ausentes(self):
        for filtros in ({"zona_id": "NO-EXISTE"}, {"variable": "temperatura"},
                        {"tipo_sensor": "NO-EXISTE"}, {"sintetico": False},
                        {"desde": "2025-01-03T00:00:00Z", "hasta": "2025-01-31T00:00:00Z"}):
            with self.subTest(filtros=filtros):
                self.assertEqual(self.resultado(**filtros), [])

    def test_separacion_de_dimensiones_y_orden_de_empates(self):
        self.assertEqual(self.resultado(self.dimensiones.repartition(3)), [
            esperado("2025-01-01T00:00:00Z", 1, "50", "50", "50", tipo_sensor="instrumento_alterno"),
            esperado("2025-01-01T00:00:00Z", 1, "10", "10", "10", variable="pm10"),
            esperado("2025-01-01T00:00:00Z", 1, "20", "20", "20", unidad="mg/m³"),
            esperado("2025-01-01T00:00:00Z", 1, "40", "40", "40", sintetico=False),
            esperado("2025-01-01T00:00:00Z", 1, "2", "2", "2"),
            esperado("2025-01-01T00:00:00Z", 1, "30", "30", "30", fuente="SIMULACION S03 B"),
            esperado("2025-01-01T00:00:00Z", 1, "60", "60", "60", zona_id="DEMO-Z2"),
        ])

    def test_temperatura_solo_si_existe_en_entrada_artificial(self):
        df = self.sesion.createDataFrame([
            lectura("C01", "2025-01-01T01:00:00Z", "21", variable="temperatura",
                    unidad="°C", tipo_sensor="termometro"),
            lectura("C02", "2025-01-01T02:00:00Z", "23", variable="temperatura",
                    unidad="°C", tipo_sensor="termometro"),
        ], ESQUEMA_LECTURAS)
        self.assertEqual(self.resultado(df, variable="temperatura"), [
            esperado("2025-01-01T00:00:00Z", 2, "22", "21", "23", variable="temperatura",
                     unidad="°C", tipo_sensor="termometro")])

    def test_vacio_preserva_esquema_en_todas_las_granularidades(self):
        esperado_schema = T.StructType([
            T.StructField("periodo_inicio", T.TimestampType(), True),
            *[T.StructField(n, T.StringType(), True) for n in
              ("zona_id", "tipo_sensor", "variable", "unidad", "fuente")],
            T.StructField("sintetico", T.BooleanType(), True),
            T.StructField("cantidad_lecturas", T.LongType(), False),
            T.StructField("valor_promedio", T.DecimalType(22, 10), True),
            T.StructField("valor_minimo", T.DecimalType(18, 6), True),
            T.StructField("valor_maximo", T.DecimalType(18, 6), True),
        ])
        vacio = self.sesion.createDataFrame([], ESQUEMA_LECTURAS)
        for granularidad in ("hora", "dia", "mes"):
            with self.subTest(granularidad=granularidad):
                salida = s03(vacio, granularidad=granularidad)
                self.assertEqual(salida.schema, esperado_schema)
                self.assertEqual(salida.collect(), [])
                self.assertEqual(s03(self.df, granularidad=granularidad).schema, esperado_schema)

    def test_una_sola_fila(self):
        df = self.df.where(F.col("lectura_id") == "muestra:DEMO-S03-T01")
        self.assertEqual(self.resultado(df), [esperado("2024-12-31T00:00:00Z", 1, "-2", "-2", "-2")])

    def test_decimales_y_redondeo_nativo_del_promedio(self):
        df = self.sesion.createDataFrame([
            lectura("P01", "2025-01-01T00:00:00Z", "0.000002"),
            lectura("P02", "2025-01-01T00:00:00Z", "0.000000"),
            lectura("P03", "2025-01-01T00:00:00Z", "0.000000"),
        ], ESQUEMA_LECTURAS)
        self.assertEqual(self.resultado(df),
                         [esperado("2025-01-01T00:00:00Z", 3, "0.0000006667", "0", "0.000002")])

    def test_valores_extremos_con_signo_sin_conversion_a_double(self):
        df = self.sesion.createDataFrame([
            lectura("P04", "2025-01-01T00:00:00Z", "999999999999.999999"),
            lectura("P05", "2025-01-01T00:00:00Z", "-999999999999.999999"),
        ], ESQUEMA_LECTURAS)
        self.assertEqual(self.resultado(df), [esperado(
            "2025-01-01T00:00:00Z", 2, "0", "-999999999999.999999", "999999999999.999999")])

    def test_duplicados_afectan_conteo_y_promedio(self):
        duplicado = self.df.where(F.col("lectura_id") == "muestra:DEMO-S03-T02")
        self.assertEqual(self.resultado(self.df.unionByName(duplicado),
                                        desde="2025-01-01T00:00:00Z", hasta="2025-01-02T00:00:00Z"),
                         [esperado("2025-01-01T00:00:00Z", 4, "2.5000025", "1.000001", "5.000005")])

    def test_columnas_requeridas(self):
        for campo in ESQUEMA_LECTURAS:
            with self.subTest(campo=campo.name), self.assertRaisesRegex(ValueError, "Falta columna"):
                s03(self.df.drop(campo.name))

    def test_tipos_incorrectos_incluido_timestamp_sin_zona(self):
        for campo in ESQUEMA_LECTURAS:
            tipo = "int" if isinstance(campo.dataType, T.StringType) else "string"
            with self.subTest(campo=campo.name), self.assertRaisesRegex(ValueError, "Tipo incorrecto"):
                s03(self.df.withColumn(campo.name, F.lit(None).cast(tipo)))
        for campo, tipo in (("fecha_utc", "timestamp_ntz"), ("valor", "decimal(19,6)"), ("valor", "double")):
            with self.subTest(campo=campo, tipo=tipo), self.assertRaisesRegex(ValueError, "Tipo incorrecto"):
                s03(self.df.withColumn(campo, F.lit(None).cast(tipo)))

    def test_nulos_rechazados_antes_de_filtrar(self):
        for campo in ESQUEMA_LECTURAS:
            invalido = self.df.withColumn(campo.name, F.lit(None).cast(campo.dataType))
            with self.subTest(campo=campo.name), self.assertRaisesRegex(ValueError, "nulos"):
                s03(invalido, zona_id="NO-EXISTE")

    def test_cadenas_vacias_y_columnas_repetidas(self):
        for campo in (c for c in ESQUEMA_LECTURAS if isinstance(c.dataType, T.StringType)):
            with self.subTest(campo=campo.name), self.assertRaisesRegex(ValueError, "cadenas vacías"):
                s03(self.df.withColumn(campo.name, F.lit("  ")))
        with self.assertRaisesRegex(ValueError, "Columnas repetidas"):
            s03(self.df.select("*", "sensor_id"))

    def test_parametros_invalidos(self):
        for parametros in (
            *({"granularidad": g} for g in ("ano", "día", "DAY", None, 1, [])),
            {"desde": "invalida"}, {"hasta": "2025-02-30T00:00:00Z"},
            {"desde": "2025-01-01"}, {"hasta": datetime(2025, 1, 1)},
            {"desde": 1}, {"desde": "2025-01-02T00:00:00Z", "hasta": "2025-01-01T00:00:00Z"},
            {"desde": "2025-01-01T00:00:00Z", "hasta": "2025-01-01T00:00:00Z"},
            *({nombre: valor} for nombre in ("zona_id", "variable", "tipo_sensor") for valor in ("", " ", 1)),
            {"sintetico": "false"}, {"sintetico": 0}, {"sintetico": 1},
        ):
            with self.subTest(parametros=parametros), self.assertRaises(ValueError):
                # Un DataFrame sin valor demuestra que los parámetros se validan primero.
                try:
                    s03(self.df.drop("valor"), **parametros)
                except ValueError as exc:
                    self.assertNotIn("Falta columna", str(exc))
                    raise

    def test_sesion_no_utc_se_rechaza_y_no_se_modifica(self):
        self.sesion.conf.set("spark.sql.session.timeZone", "America/Costa_Rica")
        try:
            with self.assertRaisesRegex(ValueError, "timeZone=UTC"):
                s03(self.df)
            self.assertEqual(self.sesion.conf.get("spark.sql.session.timeZone"), "America/Costa_Rica")
        finally:
            self.sesion.conf.set("spark.sql.session.timeZone", "UTC")

    def test_resultado_identico_con_una_y_tres_particiones(self):
        for granularidad in ("hora", "dia", "mes"):
            with self.subTest(granularidad=granularidad):
                self.assertEqual(self.resultado(self.df.repartition(1), granularidad=granularidad),
                                 self.resultado(self.df.repartition(3), granularidad=granularidad))

    def test_resultado_independiente_del_orden_fisico(self):
        invertido = self.df.orderBy(F.desc("lectura_id")).repartition(3)
        self.assertEqual(self.resultado(invertido, granularidad="mes"), self.resultado(granularidad="mes"))

    def test_equivalencia_sql_independiente_con_filtros_y_dimensiones(self):
        self.df.unionByName(self.dimensiones).createOrReplaceTempView("s03_contraste")
        try:
            for granularidad, unidad in (("hora", "HOUR"), ("dia", "DAY"), ("mes", "MONTH")):
                with self.subTest(granularidad=granularidad):
                    sql = self.sesion.sql(f"""
                        SELECT date_trunc('{unidad}', fecha_utc) AS periodo_inicio,
                               zona_id, tipo_sensor, variable, unidad, fuente, sintetico,
                               COUNT(*) AS cantidad_lecturas, AVG(valor) AS valor_promedio,
                               MIN(valor) AS valor_minimo, MAX(valor) AS valor_maximo
                        FROM s03_contraste
                        WHERE fecha_utc >= TIMESTAMP '2025-01-01 00:00:00Z'
                          AND fecha_utc < TIMESTAMP '2025-02-01 00:00:00Z'
                          AND zona_id = 'DEMO-Z1' AND variable = 'pm25'
                          AND tipo_sensor = 'particulas' AND sintetico = true
                        GROUP BY date_trunc('{unidad}', fecha_utc), zona_id, tipo_sensor,
                                 variable, unidad, fuente, sintetico
                        ORDER BY periodo_inicio, zona_id, tipo_sensor, variable, unidad, fuente, sintetico
                    """)
                    api = s03(self.sesion.table("s03_contraste"), granularidad=granularidad,
                              desde="2025-01-01T00:00:00Z", hasta="2025-02-01T00:00:00Z",
                              zona_id="DEMO-Z1", variable="pm25", tipo_sensor="particulas", sintetico=True)
                    self.assertEqual(api.schema, sql.schema)
                    self.assertEqual(api.collect(), sql.collect())
        finally:
            self.sesion.catalog.dropTempView("s03_contraste")

    def test_compatibilidad_s01_y_configuracion_sin_cambios(self):
        antes = sensores_mas_informacion(self.df).collect()
        configuracion = {k: self.sesion.conf.get(k) for k in
                         ("spark.sql.session.timeZone", "spark.sql.ansi.enabled", "spark.sql.shuffle.partitions")}
        self.resultado()
        self.assertEqual(sensores_mas_informacion(self.df).collect(), antes)
        self.assertEqual([tuple(r) for r in antes], [("DEMO-S03-A", 7), ("DEMO-S03-B", 1)])
        self.assertEqual({k: self.sesion.conf.get(k) for k in configuracion}, configuracion)

    def test_muestra_jsonl_existente_resultado_documentado(self):
        ruta = Path(__file__).resolve().parents[1] / "datos_muestra/lecturas_sinteticas.jsonl"
        df = leer_lecturas(self.sesion, str(ruta), "jsonl")
        fuente = "SIMULACION prueba unitaria S01 v1"
        self.assertEqual(self.resultado(df), [
            esperado("2024-12-31T00:00:00Z", 1, "1", "1", "1", zona_id="DEMO-Z2", fuente=fuente),
            esperado("2025-01-01T00:00:00Z", 3, "5.4068926667", "-0.125000", "12.345678", fuente=fuente),
            esperado("2025-01-01T00:00:00Z", 2, "2.5", "2", "3", zona_id="DEMO-Z2", fuente=fuente),
            esperado("2025-01-02T00:00:00Z", 2, "2.5", "0", "5", fuente=fuente),
        ])


class CliS03Test(unittest.TestCase):
    """Errores de argumentos comprobados antes de iniciar una sesión Spark."""

    def ejecutar(self, argumentos):
        salida, errores = io.StringIO(), io.StringIO()
        with patch("sys.argv", ["spark.cli", "--entrada", "sin-leer.jsonl", "--formato", "jsonl", *argumentos]):
            with redirect_stdout(salida), redirect_stderr(errores), self.assertRaises(SystemExit) as exc:
                main()
        return exc.exception.code, salida.getvalue(), errores.getvalue()

    def test_s01_rechaza_cada_parametro_exclusivo_de_s03(self):
        for consulta in ([], ["--consulta", "S01"]):
            for opcion, valor in (("--granularidad", "dia"), ("--variable", "pm25"), ("--tipo-sensor", "particulas")):
                with self.subTest(consulta=consulta, opcion=opcion):
                    codigo, _, error = self.ejecutar([*consulta, opcion, valor])
                    self.assertEqual(codigo, 2)
                    self.assertIn(f"{opcion} requieren --consulta S03", error)

    def test_s03_rechaza_granularidad_invalida(self):
        codigo, _, error = self.ejecutar(["--consulta", "S03", "--granularidad", "ano"])
        self.assertEqual(codigo, 2)
        self.assertIn("invalid choice", error)

    def test_ayuda_incluye_ambas_consultas_y_filtros(self):
        codigo, salida, _ = self.ejecutar(["--help"])
        self.assertEqual(codigo, 0)
        for texto in ("S01", "S03", "--granularidad", "--variable", "--tipo-sensor"):
            self.assertIn(texto, salida)


if __name__ == "__main__":
    unittest.main()
