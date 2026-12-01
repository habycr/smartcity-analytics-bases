"""Genera publicaciones Spark genuinas para el escenario simulado."""

import argparse
from datetime import timedelta
import json
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from uuid import uuid4

from pyspark.sql import SparkSession

from app.adapters import demo
from spark.exportar import crear_parser_exportacion, exportar_argumentos, validar_argumentos

BASE = Path(__file__).resolve().parents[1]
EXTRAS = {
    "S01": (),
    "S03": ("--granularidad", "dia"),
    "S04": ("--variable-x", "pm25", "--variable-y", "pm10"),
    "S05": (),
    "S06": ("--ventana-periodos", "3"),
    "S07": (),
    "S09": ("--anio-base", "2025", "--anio-comparacion", "2026"),
}


def prepare(root):
    parser = crear_parser_exportacion()
    snapshot = "dashboard-simulado-noviembre-2025-2026"
    suffix = uuid4().hex[:10]
    runs = {key: f"demo-{key}-{suffix}" for key in (*EXTRAS, "S10")}
    common = ["--salida", str(root), "--snapshot-id", snapshot]
    window = ["--desde", f"{demo.DEFAULT_START}T00:00:00Z",
              "--hasta", f"{demo.END + timedelta(days=1)}T00:00:00Z"]
    session = (SparkSession.builder.master("local[2]").appName("SmartCity-Dashboard-Demo")
               .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4")
               .config("spark.sql.ansi.enabled", "true").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    try:
        with TemporaryDirectory(prefix="smartcity-dashboard-input-") as temporary:
            readings = Path(temporary) / "lecturas.jsonl"
            with readings.open("w", encoding="utf-8") as file:
                for row in demo.spark_fixture_rows():
                    file.write(json.dumps(row, ensure_ascii=False) + "\n")
            for query, arguments in EXTRAS.items():
                args = parser.parse_args([*common, "--consulta", query, "--run-id", runs[query],
                                          "--entrada", str(readings), "--formato", "jsonl", "--datos", "sinteticos",
                                          *(window if query != "S09" else []), *arguments])
                validar_argumentos(parser, args)
                result = exportar_argumentos(session, args)
                print(f"{query} · {result['cantidad_resultados']} filas · {result['estado']}", flush=True)
        origins = [value for query in EXTRAS for value in ("--run-origen", runs[query])]
        args = parser.parse_args([*common, "--consulta", "S10", "--run-id", runs["S10"],
                                  "--publicaciones", str(root), *origins])
        validar_argumentos(parser, args)
        result = exportar_argumentos(session, args)
        print(f"S10 · {result['cantidad_resultados']} filas · {result['estado']}", flush=True)
    finally:
        session.stop()
    with NamedTemporaryFile(mode="w", dir=root, prefix="aprobados-", encoding="utf-8", delete=False) as pointer:
        json.dump(runs, pointer, indent=2)
        pointer.write("\n")
    Path(pointer.name).replace(root / "aprobados.json")


if __name__ == "__main__":
    command = argparse.ArgumentParser(description=__doc__)
    command.add_argument("--salida", type=Path, default=BASE / "spark" / "salidas" / "dashboard-demo")
    prepare(command.parse_args().salida.expanduser().absolute())
