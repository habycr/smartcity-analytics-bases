"""Ejecutar desde la raíz: python -m spark.cli --help."""

import argparse

from pyspark.sql import SparkSession

from spark.consultas.S01 import sensores_mas_informacion
from spark.consultas.S03 import evolucion_temporal
from spark.consultas.S04 import correlacion_variables
from spark.consultas.S06 import tendencias_temporales
from spark.consultas.S07 import detectar_anomalias
from spark.consultas.S09 import comparacion_anual
from spark.entrada import leer_lecturas


def crear_parser(*, exportacion=False):
    parser = argparse.ArgumentParser(description="Analítica Spark UTC: S01, S03, S04, S06, S07 y S09")
    parser.add_argument("--consulta", choices=("S01", "S03", "S04", "S06", "S07", "S09"), default="S01")
    parser.add_argument("--entrada", required=True)
    parser.add_argument("--formato", choices=("jsonl", "parquet"), required=True)
    parser.add_argument("--desde")
    parser.add_argument("--hasta")
    parser.add_argument("--zona-id")
    parser.add_argument("--datos", choices=("todos", "reales", "sinteticos"), default="todos")
    parser.add_argument("--granularidad", choices=("hora", "dia", "mes"), help="S03/S04/S06; por defecto dia")
    parser.add_argument("--variable", help="S03/S06/S07/S09; coincidencia exacta")
    parser.add_argument("--tipo-sensor", help="S03/S06/S07/S09; coincidencia exacta")
    parser.add_argument("--variable-x", help="S04: primera variable, obligatoria")
    parser.add_argument("--variable-y", help="S04: segunda variable, obligatoria")
    parser.add_argument("--unidad-x", help="S04: seleccionar unidad de X")
    parser.add_argument("--unidad-y", help="S04: seleccionar unidad de Y")
    parser.add_argument("--tipo-sensor-x", help="S04: seleccionar tipo de X")
    parser.add_argument("--tipo-sensor-y", help="S04: seleccionar tipo de Y")
    parser.add_argument("--min-pares", type=int, help="S04: mínimo de pares, por defecto 3")
    parser.add_argument("--ventana-periodos", type=int, help="S06: longitud móvil, por defecto 3")
    parser.add_argument("--umbral-z", type=float, help="S07: abs(z)>=umbral, por defecto 3")
    parser.add_argument("--min-observaciones", type=int, help="S07: mínimo por grupo, por defecto 3")
    parser.add_argument("--anio-base", type=int, help="S09: año inicial, obligatorio")
    parser.add_argument("--anio-comparacion", type=int, help="S09: año posterior, obligatorio")
    parser.add_argument("--perfil-anual", choices=("mes", "hora"), help="S09: por defecto mes")
    parser.add_argument("--min-celdas", type=int, help="S09: mínimo de celdas comunes, por defecto 1")
    parser.add_argument("--master", default="local[2]")
    if not exportacion:
        parser.add_argument("--limite", type=int, default=20, help="Filas mostradas, no limita el análisis")
    return parser


def validar_argumentos(parser, args):
    if getattr(args, "limite", 20) < 1:
        parser.error("--limite debe ser positivo")
    aplicables = {"granularidad": ("S03", "S04", "S06"), "variable": ("S03", "S06", "S07", "S09"),
                  "tipo_sensor": ("S03", "S06", "S07", "S09"), "ventana_periodos": ("S06",),
                  "desde": ("S01", "S03", "S04", "S06", "S07"),
                  "hasta": ("S01", "S03", "S04", "S06", "S07"),
                  "umbral_z": ("S07",), "min_observaciones": ("S07",)}
    aplicables.update({n: ("S04",) for n in ("variable_x", "variable_y", "unidad_x", "unidad_y",
                                            "tipo_sensor_x", "tipo_sensor_y", "min_pares")})
    aplicables.update({n: ("S09",) for n in ("anio_base", "anio_comparacion", "perfil_anual", "min_celdas")})
    for nombre, consultas in aplicables.items():
        if getattr(args, nombre) is not None and args.consulta not in consultas:
            parser.error(f"--{nombre.replace('_', '-')} requieren --consulta {' o '.join(consultas)}")
    if args.consulta == "S04" and (args.variable_x is None or args.variable_y is None):
        parser.error("S04 requiere --variable-x y --variable-y")
    if args.consulta == "S09" and (args.anio_base is None or args.anio_comparacion is None):
        parser.error("S09 requiere --anio-base y --anio-comparacion")


def ejecutar_consulta(lecturas, args):
    filtros = dict(
        desde=args.desde, hasta=args.hasta, zona_id=args.zona_id,
        sintetico={"todos": None, "reales": False, "sinteticos": True}[args.datos],
    )
    if args.consulta in ("S03", "S06"):
        funcion = evolucion_temporal if args.consulta == "S03" else tendencias_temporales
        extras = {} if args.consulta == "S03" else {"ventana_periodos": args.ventana_periodos if args.ventana_periodos is not None else 3}
        resultado = funcion(
            lecturas, granularidad=args.granularidad or "dia",
            variable=args.variable, tipo_sensor=args.tipo_sensor, **extras, **filtros,
        )
    elif args.consulta == "S04":
        resultado = correlacion_variables(
            lecturas, variable_x=args.variable_x, variable_y=args.variable_y,
            unidad_x=args.unidad_x, unidad_y=args.unidad_y,
            tipo_sensor_x=args.tipo_sensor_x, tipo_sensor_y=args.tipo_sensor_y,
            granularidad=args.granularidad or "dia",
            min_pares=args.min_pares if args.min_pares is not None else 3, **filtros,
        )
    elif args.consulta == "S07":
        resultado = detectar_anomalias(
            lecturas, variable=args.variable, tipo_sensor=args.tipo_sensor,
            umbral_z=args.umbral_z if args.umbral_z is not None else 3,
            min_observaciones=args.min_observaciones if args.min_observaciones is not None else 3, **filtros)
    elif args.consulta == "S09":
        resultado = comparacion_anual(
            lecturas, anio_base=args.anio_base, anio_comparacion=args.anio_comparacion,
            perfil=args.perfil_anual or "mes", min_celdas=args.min_celdas if args.min_celdas is not None else 1,
            zona_id=args.zona_id, variable=args.variable, tipo_sensor=args.tipo_sensor,
            sintetico=filtros["sintetico"])
    else:
        resultado = sensores_mas_informacion(lecturas, **filtros)
    return resultado


def main() -> None:
    parser = crear_parser()
    args = parser.parse_args()
    validar_argumentos(parser, args)
    sesion = (SparkSession.builder.appName(f"SmartCity-{args.consulta}").master(args.master)
              .config("spark.sql.session.timeZone", "UTC")
              .config("spark.sql.timestampType", "TIMESTAMP_LTZ")
              .config("spark.sql.ansi.enabled", "true")
              .getOrCreate())
    try:
        lecturas = leer_lecturas(sesion, args.entrada, args.formato)
        resultado = ejecutar_consulta(lecturas, args)
        resultado.show(args.limite, truncate=False)
    except ValueError as exc:
        parser.error(str(exc))
    finally:
        sesion.stop()


if __name__ == "__main__":
    main()
