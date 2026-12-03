"""Compatibilidad EPA: identidades, POC, coordenadas y fallos explícitos."""
import csv
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import zipfile

from cierre.catalogos_epa import audit

ROOT = Path(__file__).resolve().parents[2]


class CatalogTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.data = self.root / "datos"
        self.catalog = self.root / "catalogo"
        self.data.mkdir()
        self.catalog.mkdir()
        self.zone = "EPA-01-003-0010"
        self.sensor = self.zone + "-88101-3"
        self.site = {"State Code": "01", "County Code": "003", "Site Number": "0010",
                     "Latitude": "30.497478", "Longitude": "-87.880258", "Extraction Date": "2026-06-26",
                     "Local Site Name": "Estación original", "County Name": "Baldwin", "Owning Agency": "Agencia"}
        self.monitor = self.site | {"Parameter Code": "88101", "POC": "3",
                                   "Parameter Name": "PM2.5 - Local Conditions", "Collecting Agency": "Agencia",
                                   "Reporting Agency": "", "Last Sample Date": "2025-10-01"}
        self.location = {"id_ubicacion": self.zone, "nombre_zona": "Estación original", "distrito": "Baldwin",
                         "latitud": "30.497478", "longitud": "-87.880258"}
        self.device = {"id_sensor": self.sensor, "id_ubicacion": self.zone, "id_organismo": "1",
                       "nombre": f"Monitor EPA PM2.5 - Local Conditions {self.sensor}",
                       "tipo_sensor": "particulas", "estado": "activo", "fecha_instalacion": ""}
        self.write_csv("ubicacion", [self.location])
        self.write_csv("sensor", [self.device])
        self.write_csv("organismo_responsable", [{"id_organismo": "1", "nombre": "Agencia"}])
        self.write_zip("sites", [self.site])
        self.write_zip("monitors", [self.monitor])

    def write_csv(self, name, rows):
        with (self.catalog / (name + ".csv")).open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)

    def write_zip(self, name, rows):
        stream = io.StringIO(newline="")
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
        with zipfile.ZipFile(self.data / ("aqs_" + name + ".zip"), "w") as archive:
            archive.writestr("aqs_" + name + ".csv", stream.getvalue())

    def result(self):
        return audit(self.data, self.catalog)

    def test_identical_keeps_leading_zeros_poc_and_decimal(self):
        result = self.result()
        self.assertEqual(result["estado"], "PASS")
        self.assertEqual(result["monitors"]["encontrados"], 1)
        self.assertEqual(result["errores"], [])
        self.assertEqual(self.device["id_sensor"], "EPA-01-003-0010-88101-3")

    def test_other_poc_does_not_match(self):
        self.write_zip("monitors", [self.monitor | {"POC": "4"}])
        result = self.result()
        self.assertEqual(result["estado"], "FAIL")
        self.assertEqual(result["monitors"]["faltantes"], [self.sensor])

    def test_coordinate_difference_is_not_corrected(self):
        self.write_csv("ubicacion", [self.location | {"latitud": "30.497479"}])
        before = (self.catalog / "ubicacion.csv").read_bytes()
        self.assertEqual(self.result()["estado"], "FAIL")
        self.assertEqual((self.catalog / "ubicacion.csv").read_bytes(), before)

    def test_duplicate_official_identity_fails(self):
        self.write_zip("monitors", [self.monitor, self.monitor])
        result = self.result()
        self.assertEqual(result["estado"], "FAIL")
        self.assertEqual(result["monitors"]["duplicados_objetivo"], [self.sensor])

    def test_duplicate_integrated_identity_is_rejected(self):
        self.write_csv("sensor", [self.device, self.device])
        with self.assertRaisesRegex(ValueError, "duplicado"):
            self.result()

    def test_missing_columns_is_rejected(self):
        self.write_zip("sites", [{"State Code": "01"}])
        with self.assertRaisesRegex(ValueError, "Columnas requeridas"):
            self.result()

    def test_larger_official_population_is_not_an_incompatibility(self):
        unused = self.monitor | {"POC": "7", "Latitude": "", "Longitude": ""}
        self.write_zip("monitors", [self.monitor, unused])
        result = self.result()
        self.assertEqual(result["estado"], "PASS")
        self.assertEqual(result["monitors"]["filas"], 2)
        self.assertEqual(result["monitors"]["coordenadas_invalidas_poblacion_completa"], 1)

    def test_missing_site_fails(self):
        self.write_zip("sites", [self.site | {"Site Number": "0011"}])
        self.assertEqual(self.result()["estado"], "FAIL")

    def test_agency_difference_fails(self):
        self.write_zip("monitors", [self.monitor | {"Collecting Agency": "Otra agencia"}])
        result = self.result()
        self.assertEqual(result["estado"], "FAIL")
        self.assertTrue(any(error.get("campo") == "organismo" for error in result["errores"]))

    def test_cli_nonzero_when_incompatible(self):
        self.write_zip("monitors", [self.monitor | {"POC": "4"}])
        output = self.root / "evidencia.json"
        process = subprocess.run([sys.executable, "-m", "cierre.catalogos_epa", "--datos", str(self.data),
                                  "--catalogo", str(self.catalog), "--salida", str(output)], cwd=ROOT,
                                 capture_output=True, text=True)
        self.assertEqual(process.returncode, 1)
        self.assertEqual(json.loads(output.read_text())["estado"], "FAIL")


if __name__ == "__main__":
    unittest.main()
