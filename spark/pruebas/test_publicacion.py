"""Publicación real Spark con muestras pequeñas; sin servicios externos."""
import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import SparkSession

from spark.contrato import ESQUEMA_LECTURAS
from spark.consultas.S01 import sensores_mas_informacion
from spark.consultas.S03 import evolucion_temporal
from spark.consultas.S04 import correlacion_variables
from spark.consultas.S06 import tendencias_temporales
from spark.consultas.S07 import detectar_anomalias
from spark.consultas.S09 import comparacion_anual
from spark.entrada import leer_lecturas
from spark.publicacion import leer_publicacion, publicar, validar_manifiesto
from spark.pruebas.test_s03 import lectura

MUESTRA = Path(__file__).resolve().parents[1] / "datos_muestra/anual_anomalias_sinteticas.jsonl"


def consultas(df):
    return {"S01": lambda: sensores_mas_informacion(df),
        "S03": lambda: evolucion_temporal(df),
        "S04": lambda: correlacion_variables(df, variable_x="pm25", variable_y="pm10"),
        "S06": lambda: tendencias_temporales(df),
        "S07": lambda: detectar_anomalias(df),
        "S09": lambda: comparacion_anual(df, anio_base=2025, anio_comparacion=2026)}


class PublicacionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("test-J4")
            .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC").config("spark.sql.timestampType", "TIMESTAMP_LTZ")
            .config("spark.sql.ansi.enabled", "true").getOrCreate())
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.df = leer_lecturas(cls.spark, str(MUESTRA), "jsonl").cache()
        cls.df.count()
        cls.addClassCleanup(cls.df.unpersist)

    def test_seis_consultas_valores_esquemas_y_ambos_formatos(self):
        cantidades = {"S01": 3, "S03": 13, "S04": 2, "S06": 13, "S07": 23, "S09": 3}
        with tempfile.TemporaryDirectory() as tmp:
            for consulta, funcion in consultas(self.df).items():
                with self.subTest(consulta=consulta):
                    original = funcion().cache()
                    try:
                        self.assertEqual(original.count(), cantidades[consulta])
                        m = publicar(original, consulta=consulta, salida=tmp, run_id=consulta, snapshot_id="fixture-23-sintetico")
                        self.assertEqual(m["cantidad_resultados"], cantidades[consulta])
                        self.assertEqual(m["esquema_salida"], original.schema.jsonValue())
                        for formato in ("parquet", "jsonl"):
                            leido, manifiesto = leer_publicacion(self.spark, Path(tmp)/consulta, formato)
                            self.assertEqual(manifiesto["motor"], "Apache Spark")
                            self.assertEqual(leido.exceptAll(original).count() + original.exceptAll(leido).count(), 0)
                        if consulta == "S04":
                            r = leido.where("estado='calculada'").first()
                            self.assertAlmostEqual(r.correlacion_pearson, 1.0)
                            self.assertEqual(r.cantidad_pares, 6)
                        elif consulta == "S07":
                            self.assertEqual(leido.where("es_anomalia").count(), 1)
                        elif consulta == "S09":
                            r = leido.where("variable='pm25' AND comparable").first()
                            self.assertEqual((r.promedio_base, r.promedio_comparacion), (Decimal(2), Decimal(4)))
                    finally:
                        original.unpersist()

    def test_precision_decimal_timestamp_microsegundos_y_null_explicito(self):
        df = self.spark.createDataFrame([lectura("preciso", "2025-01-01T23:59:59.999999Z", "999999999999.123456")], ESQUEMA_LECTURAS)
        r = detectar_anomalias(df)
        with tempfile.TemporaryDirectory() as tmp:
            publicar(r, consulta="S07", salida=tmp, run_id="precision", snapshot_id="sintetico")
            for formato in ("parquet", "jsonl"):
                leido, _ = leer_publicacion(self.spark, Path(tmp)/"precision", formato)
                fila = leido.first()
                self.assertEqual(fila.valor, Decimal("999999999999.123456"))
                self.assertEqual(fila.fecha_utc.microsecond, 999999)
                self.assertIsNone(fila.es_anomalia)
                self.assertIsNone(fila.z_score)
            lineas = [linea for f in (Path(tmp)/"precision/jsonl").glob("part-*.json") for linea in f.read_text().splitlines()]
            raw = json.loads(lineas[0])  # Una única fila sintética.
            self.assertEqual(raw["fecha_utc"], "2025-01-01T23:59:59.999999Z")
            self.assertEqual(raw["valor"], "999999999999.123456")
            self.assertIn("es_anomalia", raw)
            self.assertIsNone(raw["es_anomalia"])

    def test_vacios_de_las_seis_consultas_conservan_esquema(self):
        with tempfile.TemporaryDirectory() as tmp:
            for consulta, funcion in consultas(self.df.limit(0)).items():
                with self.subTest(consulta=consulta):
                    original = funcion()
                    publicar(original, consulta=consulta, salida=tmp, run_id=consulta, snapshot_id="vacio-sintetico")
                    for formato in ("parquet", "jsonl"):
                        df, m = leer_publicacion(self.spark, Path(tmp)/consulta, formato)
                        self.assertEqual((df.count(), m["cantidad_resultados"]), (0, 0))
                        self.assertEqual([(c.name, c.dataType) for c in df.schema], [(c.name, c.dataType) for c in original.schema])

    def test_run_id_no_sobrescribe_y_no_reutiliza_otra_consulta(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = sensores_mas_informacion(self.df)
            publicar(r, consulta="S01", salida=tmp, run_id="mismo", snapshot_id="sintetico")
            ruta = Path(tmp)/"mismo/manifiesto.json"
            anterior = ruta.read_bytes()
            for consulta in ("S01", "S03"):
                with self.assertRaises(FileExistsError):
                    publicar(r, consulta=consulta, salida=tmp, run_id="mismo", snapshot_id="otro")
            self.assertEqual(ruta.read_bytes(), anterior)

    def test_rutas_run_id_y_metadatos_invalidos(self):
        r = sensores_mas_informacion(self.df)
        with tempfile.TemporaryDirectory() as tmp:
            for run_id in ("", "../salir", "a/b", "a:b", "a"*81):
                with self.subTest(run_id=run_id), self.assertRaises(ValueError):
                    publicar(r, consulta="S01", salida=tmp, run_id=run_id, snapshot_id="s")
            for ruta in ("/", ".", "../fuera", "s3://bucket/clave", "a/.git/b"):
                with self.subTest(ruta=ruta), self.assertRaises(ValueError):
                    publicar(r, consulta="S01", salida=ruta, run_id="valido", snapshot_id="s")
            enlace = Path(tmp)/"enlace"
            enlace.symlink_to(tmp, target_is_directory=True)
            with self.assertRaises(ValueError):
                publicar(r, consulta="S01", salida=enlace, run_id="r", snapshot_id="s")
            with self.assertRaises(ValueError):
                publicar(r, consulta="S01", salida=tmp, run_id="r", snapshot_id="s", parametros={"password": "secreto"})
            with self.assertRaises(ValueError):
                publicar(r, consulta="S01", salida=tmp, run_id="r", snapshot_id="s", parametros=[])

    def test_manifiestos_no_completados_y_conteos_alterados(self):
        with tempfile.TemporaryDirectory() as tmp:
            publicar(sensores_mas_informacion(self.df), consulta="S01", salida=tmp, run_id="r", snapshot_id="sintetico")
            ruta = Path(tmp)/"r/manifiesto.json"
            original = json.loads(ruta.read_text())
            for cambios in ({"estado": "EN_PROCESO"}, {"version_contrato": "otra"}, {"ruta_resultados": {"parquet": "../../x"}},
                            {"formato": ["csv"]}, {"fecha_ejecucion_utc": "2026-01-01T00:00:00-06:00"}):
                with self.subTest(cambios=cambios), self.assertRaises(ValueError):
                    validar_manifiesto({**original, **cambios})
            ruta.write_text(json.dumps({**original, "cantidad_resultados": 999}))
            with self.assertRaisesRegex(ValueError, "Conteo"):
                leer_publicacion(self.spark, ruta.parent)

    def test_jsonl_alterado_no_redondea_ni_acepta_timestamp_sin_utc(self):
        r = detectar_anomalias(self.df.limit(1))
        with tempfile.TemporaryDirectory() as tmp:
            publicar(r, consulta="S07", salida=tmp, run_id="r", snapshot_id="sintetico")
            parte = next(p for p in (Path(tmp)/"r/jsonl").glob("part-*.json") if p.stat().st_size)
            original = parte.read_text()
            for cambio in ({"valor": "1.1234567"}, {"fecha_utc": "2025-01-01T00:00:00"}):
                raw = json.loads(original)
                parte.write_text(json.dumps({**raw, **cambio})+"\n")
                # Hadoop local checksum detectaría primero la edición externa;
                # se elimina solo el checksum de ESTE archivo temporal del test.
                checksum = parte.with_name("."+parte.name+".crc")
                checksum.unlink(missing_ok=True)
                with self.subTest(cambio=cambio), self.assertRaises(ValueError):
                    leer_publicacion(self.spark, Path(tmp)/"r", "jsonl")
            parte.write_text(original)

    def test_reproduccion_y_separacion_entre_ejecuciones(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = sensores_mas_informacion(self.df)
            for run in ("primera", "segunda"):
                publicar(r, consulta="S01", salida=tmp, run_id=run, snapshot_id="mismo-snapshot")
            a, ma = leer_publicacion(self.spark, Path(tmp)/"primera", "jsonl")
            b, mb = leer_publicacion(self.spark, Path(tmp)/"segunda", "parquet")
            self.assertNotEqual(ma["run_id"], mb["run_id"])
            self.assertEqual(a.exceptAll(b).count() + b.exceptAll(a).count(), 0)

    def test_fallo_intermedio_se_registra_y_no_se_publica_completo(self):
        with tempfile.TemporaryDirectory() as tmp:
            with patch("spark.publicacion._para_json", side_effect=RuntimeError("fallo de escritura inyectado")):
                with self.assertRaises(RuntimeError):
                    publicar(sensores_mas_informacion(self.df), consulta="S01", salida=tmp, run_id="fallido", snapshot_id="sintetico")
            m = json.loads((Path(tmp)/"fallido/manifiesto.json").read_text())
            self.assertEqual(m["estado"], "FALLIDO")
            self.assertEqual(m["error_tipo"], "RuntimeError")
            with self.assertRaises(ValueError):
                leer_publicacion(self.spark, Path(tmp)/"fallido")

    def test_sesion_no_utc_rechazada(self):
        r = sensores_mas_informacion(self.df)
        self.spark.conf.set("spark.sql.session.timeZone", "America/Costa_Rica")
        try:
            with tempfile.TemporaryDirectory() as tmp, self.assertRaisesRegex(ValueError, "UTC"):
                publicar(r, consulta="S01", salida=tmp, run_id="r", snapshot_id="s")
        finally:
            self.spark.conf.set("spark.sql.session.timeZone", "UTC")


if __name__ == "__main__":
    unittest.main()
