"""Agregaciones de solo lectura; lectura/cálculo/red/escritura inseparables."""
import argparse
import json
import time
import uuid
from pathlib import Path

from bson import json_util
from pymongo.errors import PyMongoError

from benchmarks.contrato_resultados import VERSION, ahora, entorno, escribir_json, validar_registro
from benchmarks.mongo import conectar, huella_coleccion, pipeline
from benchmarks.semantica import Huella, canonico, normalizar_filtros, normalizar_resultado_mongo
from benchmarks.snapshot import leer_snapshot


def ejecutar(coleccion, manifiesto, salida, casos=("sensores", "diaria"), repeticiones=3, filtros=None):
    if type(repeticiones) is not int or repeticiones < 3:
        raise ValueError("Se requieren al menos tres repeticiones")
    m, _ = leer_snapshot(manifiesto)
    if m["origen"] != {"base": coleccion.database.name, "coleccion": coleccion.name}:
        raise ValueError("Origen distinto del snapshot: NO_COMPARABLE")
    entrada = huella_coleccion(coleccion)  # Valida TODA la entrada antes de filtrar.
    if entrada != m["huella"]:
        raise ValueError("Población MongoDB distinta: NO_COMPARABLE")
    raiz = Path(salida)
    raiz.mkdir(parents=True, exist_ok=False)
    registros = []
    version = coleccion.database.client.server_info()["version"]
    indices = list(coleccion.list_indexes())  # Solo metadatos; no documentos.
    for caso in casos:
        f = normalizar_filtros(caso, filtros or {})
        pasos = pipeline(caso, f)
        referencia = None
        for repeticion in range(1, repeticiones+1):
            run_id = f"{caso}-existentes-{repeticion}-{uuid.uuid4().hex[:12]}"
            carpeta = raiz / run_id
            carpeta.mkdir()
            h = Huella()
            # Cronómetro incluye apertura, agotamiento del cursor y escritura completa.
            t = time.perf_counter()
            with (carpeta / "resultados.jsonl").open("x", encoding="utf-8") as archivo:
                with coleccion.aggregate(pasos, allowDiskUse=True, collation={"locale": "simple"}, batchSize=2000) as cursor:
                    for doc in cursor:
                        r = normalizar_resultado_mongo(doc, caso)
                        archivo.write(canonico(r) + "\n")
                        h.agregar(r)
            total = time.perf_counter()-t
            huella = h.resultado()
            if referencia is not None and huella != referencia:
                raise ValueError("Resultados MongoDB cambiaron entre repeticiones")
            referencia = huella
            plan = coleccion.database.command("explain", {"aggregate": coleccion.name,
                "pipeline": pasos, "cursor": {}, "allowDiskUse": True, "collation": {"locale": "simple"}},
                verbosity="queryPlanner")
            (carpeta / "plan.json").write_text(json_util.dumps(plan, indent=2), encoding="utf-8")
            r = {"version_contrato": VERSION, "run_id": run_id, "tecnologia": "MongoDB",
                "consulta": caso, "variante": "indices_existentes", "repeticion": repeticion,
                "fecha_utc": ahora(), "version_motor": version, "entorno": entorno(),
                "configuracion": {"indices": json.loads(json_util.dumps(indices)), "allowDiskUse": True,
                    "collation": "simple", "formato_salida": "JSONL cliente", "escrituras_bd": False},
                "registros_entrada": entrada["filas"], "cantidad_resultados": huella["filas"],
                "snapshot_id": m["snapshot_id"], "sha256_archivo": m["sha256"],
                "huella_entrada": entrada, "huella_resultado": huella, "filtros": f,
                "plan": str(carpeta / "plan.json"),
                "segundos": {"lectura_validacion": None, "procesamiento": None, "escritura": None, "total": total},
                "alcance_medicion": "pipeline_completo_jsonl", "estado": "OK",
                "validacion": {"poblacion": True, "resultado_entre_repeticiones": True,
                               "equivalencia_spark": "PENDIENTE_COMPARADOR"},
                "advertencias": ["Lectura+cálculo+red+normalización+huella+escritura medidas conjuntamente",
                    "Validación de población y explain fuera del tiempo; caché servidor/SO no controlada",
                    "Promedio Decimal128 normalizado HALF_UP a escala 10 en el cliente"], "errores": []}
            validar_registro(r)
            registros.append(r)
            escribir_json(carpeta / "metricas.json", r)
    # Si cambió la colección, los archivos parciales permanecen sin registros.json válido.
    if huella_coleccion(coleccion) != entrada:
        raise ValueError("La colección cambió durante el benchmark: NO_COMPARABLE")
    escribir_json(raiz / "registros.json", registros)
    return registros


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--snapshot", required=True)
    p.add_argument("--salida", required=True)
    p.add_argument("--caso", choices=("sensores", "diaria", "ambos"), default="ambos")
    p.add_argument("--repeticiones", type=int, default=3)
    p.add_argument("--filtros", type=json.loads, default={})
    a = p.parse_args()
    cliente = None
    try:
        cliente, c = conectar()
        r = ejecutar(c, a.snapshot, a.salida, ("sensores", "diaria") if a.caso == "ambos" else (a.caso,), a.repeticiones, a.filtros)
        print(json.dumps({"ejecuciones": len(r), "estado": "OK"}))
    except (ValueError, OSError, PyMongoError) as exc:
        # No exponer los mensajes del driver, que pueden contener credenciales.
        p.exit(2, f"Benchmark MongoDB no completado ({type(exc).__name__}); servicio/configuración/snapshot pendientes.\n")
    finally:
        if cliente:
            cliente.close()


if __name__ == "__main__":
    main()
