"""Prueba de Spark con una muestra de los ZIP EPA locales, sin modificar bases."""

import argparse
from collections import Counter
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F

from postgres.carga import FILES, KIND, SOURCE, UNIT, parse_measurement, selected_rows, site_key, stable_measurement_id
from spark.exportar import crear_parser_exportacion, exportar_argumentos, validar_argumentos
from spark.publicacion import leer_publicacion


def verify(data, root):
    parser = crear_parser_exportacion()
    with TemporaryDirectory(prefix="smartcity-epa-fixture-") as temporary:
        path = Path(temporary) / "lecturas.jsonl"
        counts = Counter()
        metrics = Counter()
        with path.open("w", encoding="utf-8") as destination:
            for name, parameter, variable, raw_unit in FILES:
                for _, row in selected_rows(data / name, 500, "primeras"):
                    selected = parse_measurement(row, parameter, raw_unit, metrics)
                    if selected is None:
                        continue
                    sensor, when, value = selected
                    if value != round(value, 6):
                        raise ValueError("El valor EPA excede la precisión del contrato Spark.")
                    result = {
                        "lectura_id": str(stable_measurement_id(sensor, parameter, when)),
                        "sensor_id": sensor, "zona_id": site_key(row), "tipo_sensor": KIND,
                        "variable": variable, "valor": format(value, ".6f"), "unidad": UNIT,
                        "fecha_utc": when.isoformat().replace("+00:00", "Z"),
                        "fuente": SOURCE, "sintetico": False,
                    }
                    destination.write(json.dumps(result, ensure_ascii=False) + "\n")
                    counts[variable] += 1
        if set(counts) != {"pm25", "pm10"}:
            raise ValueError("La muestra necesita lecturas de las dos variables EPA.")
        args = parser.parse_args([
            "--consulta", "S03", "--entrada", str(path), "--formato", "jsonl", "--datos", "reales",
            "--salida", str(root), "--run-id", "muestra-epa-s03", "--snapshot-id", "epa-2025-primeras-500-por-variable",
        ])
        validar_argumentos(parser, args)
        spark = (SparkSession.builder.master("local[2]").appName("SmartCity-Verificar-EPA")
                 .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4")
                 .getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            exportar_argumentos(spark, args)
            result, manifest = leer_publicacion(spark, root / args.run_id)
            calculated = {row["variable"]: row["lecturas"] for row in result.groupBy("variable")
                          .agg(F.sum("cantidad_lecturas").alias("lecturas")).take(3)}
            if calculated != counts:
                raise ValueError("El conteo por variable no coincide con las observaciones del ETL.")
            print(json.dumps({"entradas": counts, "filas_s03": manifest["cantidad_resultados"],
                              "run_id": args.run_id, "estado": "VERIFICADO"}, ensure_ascii=False))
        finally:
            spark.stop()
    (root / "aprobados.json").write_text(json.dumps({"S03": args.run_id}), encoding="utf-8")


if __name__ == "__main__":
    command = argparse.ArgumentParser(description=__doc__)
    command.add_argument("--datos", type=Path, default=Path("datos/reales"))
    command.add_argument("--salida", type=Path, required=True)
    args = command.parse_args()
    verify(args.datos, args.salida.absolute())
