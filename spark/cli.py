"""Ejecutar desde la raíz: python -m spark.cli --help."""

import argparse

from pyspark.sql import SparkSession

from spark.consultas.S01 import sensores_mas_informacion
from spark.consultas.S03 import evolucion_temporal
from spark.entrada import leer_lecturas


def main() -> None:
    parser = argparse.ArgumentParser(description="S01: lecturas por sensor; S03: evolución temporal UTC")
    parser.add_argument("--consulta", choices=("S01", "S03"), default="S01")
    parser.add_argument("--entrada", required=True)
    parser.add_argument("--formato", choices=("jsonl", "parquet"), required=True)
    parser.add_argument("--desde")
    parser.add_argument("--hasta")
    parser.add_argument("--zona-id")
    parser.add_argument("--datos", choices=("todos", "reales", "sinteticos"), default="todos")
    parser.add_argument("--granularidad", choices=("hora", "dia", "mes"), help="Solo S03; por defecto dia")
    parser.add_argument("--variable", help="Solo S03; coincidencia exacta")
    parser.add_argument("--tipo-sensor", help="Solo S03; coincidencia exacta")
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--limite", type=int, default=20, help="Filas mostradas, no limita el análisis")
    args = parser.parse_args()
    if args.limite < 1:
        parser.error("--limite debe ser positivo")
    exclusivos = [nombre for nombre in ("granularidad", "variable", "tipo_sensor")
                  if getattr(args, nombre) is not None]
    if args.consulta == "S01" and exclusivos:
        parser.error(f"{', '.join('--' + n.replace('_', '-') for n in exclusivos)} requieren --consulta S03")
    sesion = (SparkSession.builder.appName(f"SmartCity-{args.consulta}").master(args.master)
              .config("spark.sql.session.timeZone", "UTC")
              .config("spark.sql.timestampType", "TIMESTAMP_LTZ")
              .config("spark.sql.ansi.enabled", "true")
              .getOrCreate())
    try:
        lecturas = leer_lecturas(sesion, args.entrada, args.formato)
        filtros = dict(
            desde=args.desde, hasta=args.hasta, zona_id=args.zona_id,
            sintetico={"todos": None, "reales": False, "sinteticos": True}[args.datos],
        )
        if args.consulta == "S03":
            resultado = evolucion_temporal(
                lecturas, granularidad=args.granularidad or "dia",
                variable=args.variable, tipo_sensor=args.tipo_sensor, **filtros,
            )
        else:
            resultado = sensores_mas_informacion(lecturas, **filtros)
        resultado.show(args.limite, truncate=False)
    except ValueError as exc:
        parser.error(str(exc))
    finally:
        sesion.stop()


if __name__ == "__main__":
    main()
