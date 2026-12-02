"""CLI de publicación; reutiliza el parser y despacho de las consultas."""
import json

from pyspark.sql import SparkSession

from spark.cli import crear_parser, ejecutar_fuente, validar_argumentos
from spark.publicacion import publicar, validar_run_id


def crear_parser_exportacion():
    p = crear_parser(exportacion=True)
    p.description = "Exportar resultados Spark tipados a Parquet y JSONL por run_id"
    p.add_argument("--salida", required=True, help="Directorio local de publicaciones")
    p.add_argument("--run-id", required=True, help="Identificador nuevo; nunca sobrescribe")
    p.add_argument("--snapshot-id", required=True, help="Referencia a la instantánea de entrada, sin secretos")
    return p


def metadatos(args):
    if args.consulta == "S10":
        return {}, {}
    filtros = {"zona_id": args.zona_id,
        "sintetico": {"todos": None, "reales": False, "sinteticos": True}[args.datos]}
    if args.consulta != "S09":
        filtros.update(desde=args.desde, hasta=args.hasta)
    if args.consulta in ("S03", "S05", "S06", "S07", "S09"):
        filtros.update(variable=args.variable, tipo_sensor=args.tipo_sensor)
    if args.consulta in ("S05", "S02", "S08"):
        filtros["fuente"] = args.fuente
    parametros = {}
    nombres = {"S01": (), "S02": (), "S08": (), "S03": ("granularidad",),
        "S04": ("variable_x", "variable_y", "unidad_x", "unidad_y", "tipo_sensor_x", "tipo_sensor_y", "granularidad", "min_pares"),
        "S05": ("perfil_movilidad",),
        "S06": ("granularidad", "ventana_periodos"), "S07": ("umbral_z", "min_observaciones"),
        "S09": ("anio_base", "anio_comparacion", "perfil_anual", "min_celdas")}
    defaults = {"granularidad": "dia", "min_pares": 3, "ventana_periodos": 3, "perfil_movilidad": False,
                "umbral_z": 3, "min_observaciones": 3, "perfil_anual": "mes", "min_celdas": 1}
    for nombre in nombres[args.consulta]:
        valor = getattr(args, nombre)
        parametros["perfil" if nombre == "perfil_anual" else nombre] = defaults.get(nombre) if valor is None else valor
    return parametros, filtros


def exportar_argumentos(sesion, args):
    """Tramo completo reutilizable por pruebas, sin crear una segunda sesión."""
    resultado = ejecutar_fuente(sesion, args)
    parametros, filtros = metadatos(args)
    return publicar(resultado, consulta=args.consulta, salida=args.salida,
        run_id=args.run_id, snapshot_id=args.snapshot_id, parametros=parametros, filtros=filtros)


def main():
    p = crear_parser_exportacion()
    args = p.parse_args()
    validar_argumentos(p, args)
    try:
        validar_run_id(args.run_id)
    except ValueError as exc:
        p.error(str(exc))
    sesion = (SparkSession.builder.master(args.master).appName(f"SmartCity-publicar-{args.consulta}")
        .config("spark.sql.session.timeZone", "UTC").config("spark.sql.timestampType", "TIMESTAMP_LTZ")
        .config("spark.sql.ansi.enabled", "true").getOrCreate())
    try:
        print(json.dumps(exportar_argumentos(sesion, args), ensure_ascii=False, indent=2))
    except (ValueError, OSError) as exc:
        p.error(f"Publicación rechazada: {type(exc).__name__}; verifique parámetros, entrada y run_id nuevo")
    finally:
        sesion.stop()


if __name__ == "__main__":
    main()
