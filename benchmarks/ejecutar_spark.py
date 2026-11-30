"""Tres repeticiones intercaladas; cambia solamente shuffle.partitions."""
import argparse
import contextlib
import io
import json
import time
import uuid
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession

from benchmarks.contrato_resultados import VERSION, ahora, entorno, escribir_json, validar_registro
from benchmarks.semantica import huella_df, json_intercambio, normalizar_filtros, operacion_spark
from benchmarks.snapshot import leer_snapshot
from spark.contrato import validar_lecturas
from spark.entrada import leer_lecturas


def ejecutar(sesion, manifiesto, salida, casos=("sensores", "diaria"), repeticiones=3, filtros=None):
    if type(repeticiones) is not int or repeticiones < 3:
        raise ValueError("Se requieren al menos tres repeticiones")
    m, archivo = leer_snapshot(manifiesto)
    raiz = Path(salida)
    raiz.mkdir(parents=True, exist_ok=False)
    registros, referencias = [], {}
    for caso in casos:
        f = normalizar_filtros(caso, filtros or {})
        # Ensayo de equivalencia ANTES de medir, independiente de los tiempos.
        df = leer_lecturas(sesion, str(archivo), "jsonl").persist(StorageLevel.MEMORY_AND_DISK)
        try:
            validar_lecturas(df)
            poblacion = huella_df(df, poblacion=True)
            if poblacion != m["huella"]:
                raise ValueError("Población Spark distinta del manifiesto")
            for variante, particiones in (("base", 8), ("shuffle2", 2)):
                sesion.conf.set("spark.sql.shuffle.partitions", str(particiones))
                sesion.conf.set("spark.sql.adaptive.enabled", "false")
                h = huella_df(operacion_spark(df, caso, f))
                if caso in referencias and h != referencias[caso]:
                    raise ValueError("Variantes Spark no equivalentes; no se miden")
                referencias[caso] = h
        finally:
            df.unpersist(blocking=True)
        for repeticion in range(1, repeticiones+1):
            variantes = [("base", 8), ("shuffle2", 2)]
            if repeticion % 2 == 0:
                variantes.reverse()
            for variante, particiones in variantes:
                run_id = f"{caso}-{variante}-{repeticion}-{uuid.uuid4().hex[:12]}"
                carpeta = raiz / run_id
                carpeta.mkdir()
                sesion.conf.set("spark.sql.shuffle.partitions", str(particiones))
                sesion.conf.set("spark.sql.adaptive.enabled", "false")
                df = resultado = None
                try:
                    t = time.perf_counter()
                    df = leer_lecturas(sesion, str(archivo), "jsonl").persist(StorageLevel.MEMORY_AND_DISK)
                    validar_lecturas(df)
                    n = df.count()  # Materializa TODAS las columnas de la caché.
                    t1 = time.perf_counter()
                    resultado = operacion_spark(df, caso, f).persist(StorageLevel.MEMORY_AND_DISK)
                    cantidad = resultado.count()  # Caché completa evita pruning del AVG.
                    t2 = time.perf_counter()
                    json_intercambio(resultado).write.mode("errorifexists").option("ignoreNullFields", "false").json(str(carpeta / "resultados"))
                    t3 = time.perf_counter()
                    huella_entrada = huella_df(df, poblacion=True)
                    huella = huella_df(resultado)
                    if huella_entrada != m["huella"] or huella != referencias[caso]:
                        raise ValueError("Cambió la entrada o el resultado durante la medición")
                    plan = io.StringIO()
                    with contextlib.redirect_stdout(plan):
                        # Plan sin wrapper de caché, para revisar agregados/shuffle.
                        operacion_spark(df, caso, f).explain(mode="formatted")
                    (carpeta / "plan.txt").write_text(plan.getvalue(), encoding="utf-8")
                    r = {"version_contrato": VERSION, "run_id": run_id, "tecnologia": "Spark",
                        "consulta": caso, "variante": variante, "repeticion": repeticion,
                        "fecha_utc": ahora(), "version_motor": sesion.version, "entorno": entorno(),
                        "configuracion": {"master": sesion.sparkContext.master, "shuffle_partitions": particiones,
                            "aqe": False, "zona_horaria": "UTC", "ansi": True,
                            "cache_fases": "MEMORY_AND_DISK en entrada y salida; liberada entre repeticiones",
                            "particiones_entrada": df.rdd.getNumPartitions(), "formato_salida": "JSONL distribuido"},
                        "registros_entrada": n, "cantidad_resultados": cantidad,
                        "snapshot_id": m["snapshot_id"], "sha256_archivo": m["sha256"],
                        "huella_entrada": huella_entrada, "huella_resultado": huella,
                        "filtros": f, "plan": str(carpeta / "plan.txt"),
                        "segundos": {"lectura_validacion": t1-t, "procesamiento": t2-t1,
                                     "escritura": t3-t2, "total": t3-t},
                        "alcance_medicion": "pipeline_completo_jsonl", "estado": "OK",
                        "validacion": {"poblacion": True, "equivalencia_previa": True, "resultado": True},
                        "advertencias": ["JVM y cachés del SO calientes/no controladas; arranque excluido",
                            "Las fases usan materializaciones intermedias; no suman el costo de huellas/planes",
                            "Lectura incluye parseo, validación y caché; procesamiento repite validación sobre caché"],
                        "errores": []}
                    validar_registro(r)
                    escribir_json(carpeta / "metricas.json", r)
                    registros.append(r)
                finally:
                    if resultado is not None:
                        resultado.unpersist(blocking=True)
                    if df is not None:
                        df.unpersist(blocking=True)
    escribir_json(raiz / "registros.json", registros)
    return registros


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--snapshot", required=True)
    p.add_argument("--salida", required=True)
    p.add_argument("--caso", choices=("sensores", "diaria", "ambos"), default="ambos")
    p.add_argument("--repeticiones", type=int, default=3)
    p.add_argument("--filtros", type=json.loads, default={})
    p.add_argument("--master", default="local[2]")
    a = p.parse_args()
    if a.repeticiones < 3:
        p.error("--repeticiones debe ser >=3")
    sesion = (SparkSession.builder.master(a.master).appName("SmartCity-J3")
        .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.timestampType", "TIMESTAMP_LTZ").config("spark.sql.ansi.enabled", "true").getOrCreate())
    sesion.sparkContext.setLogLevel("ERROR")
    try:
        casos = ("sensores", "diaria") if a.caso == "ambos" else (a.caso,)
        r = ejecutar(sesion, a.snapshot, a.salida, casos, a.repeticiones, a.filtros)
        print(json.dumps({"ejecuciones": len(r), "estado": "OK"}))
    except (ValueError, OSError) as exc:
        p.exit(2, f"Benchmark Spark no completado ({type(exc).__name__}); no se acredita OK.\n")
    finally:
        sesion.stop()


if __name__ == "__main__":
    main()
