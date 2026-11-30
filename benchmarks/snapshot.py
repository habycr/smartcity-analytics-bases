"""Extracción acotada a reproducir el experimento; no reemplaza curated/ETL."""
import argparse
import hashlib
import json
import time
from pathlib import Path

from benchmarks.contrato_resultados import ahora, entorno, escribir_json, identificador, validar_huella
from benchmarks.mongo import conectar, documentos, huella_coleccion
from benchmarks.semantica import CAMPOS_POBLACION, Huella, canonico


def sha_archivo(ruta):
    h = hashlib.sha256()
    with Path(ruta).open("rb") as f:
        for bloque in iter(lambda: f.read(1024*1024), b""):
            h.update(bloque)
    return h.hexdigest()


def extraer(coleccion, salida, snapshot_id):
    identificador(snapshot_id)
    raiz = Path(salida)
    raiz.mkdir(parents=True, exist_ok=False)
    t = time.perf_counter()
    h = Huella()
    fuentes, variables, naturaleza = {}, {}, {"reales": 0, "sinteticas": 0}
    desde = hasta = None
    ruta = raiz / "datos.jsonl"
    with ruta.open("x", encoding="utf-8") as f:
        for r in documentos(coleccion):
            f.write(canonico(r) + "\n")
            h.agregar({k: r[k] for k in CAMPOS_POBLACION})
            for resumen, campo in ((fuentes, "fuente"), (variables, "variable")):
                # Metadatos acotados; nunca se acumulan las observaciones.
                if r[campo] not in resumen and len(resumen) >= 100:
                    raise ValueError("Demasiadas categorías para el manifiesto experimental")
                resumen[r[campo]] = resumen.get(r[campo], 0) + 1
            naturaleza["sinteticas" if r["sintetico"] else "reales"] += 1
            desde = min(desde, r["fecha_utc"]) if desde else r["fecha_utc"]
            hasta = max(hasta, r["fecha_utc"]) if hasta else r["fecha_utc"]
    posterior = huella_coleccion(coleccion)
    if posterior != h.resultado():
        raise ValueError("La colección cambió durante la extracción; snapshot rechazado")
    m = {"version": "smartcity.snapshot.experimental.v1", "snapshot_id": snapshot_id,
        "fecha_utc": ahora(), "origen": {"base": coleccion.database.name, "coleccion": coleccion.name},
        "archivo": "datos.jsonl", "formato": "jsonl", "sha256": sha_archivo(ruta),
        "bytes_jsonl_sin_compresion": ruta.stat().st_size, "huella": h.resultado(),
        "fuentes": fuentes, "variables": variables, "naturaleza": naturaleza,
        "desde": desde, "hasta": hasta, "segundos_extraccion_verificacion": time.perf_counter()-t,
        "entorno": entorno(), "aislamiento": "dos barridos iguales; no transacción; requiere fuente sin escritores",
        "estado": "VERIFICADO", "propuesta": "Solo benchmark; curated y aprobación de contrato pendientes de Edward/Dylan"}
    escribir_json(raiz / "snapshot.json", m)
    return m


def leer_snapshot(ruta):
    ruta = Path(ruta)
    m = json.loads(ruta.read_text(encoding="utf-8"))
    if m.get("version") != "smartcity.snapshot.experimental.v1" or m.get("estado") != "VERIFICADO" or m.get("archivo") != "datos.jsonl":
        raise ValueError("Manifiesto experimental inválido")
    identificador(m["snapshot_id"])
    validar_huella(m["huella"])
    archivo = ruta.parent / m["archivo"]
    if sha_archivo(archivo) != m["sha256"]:
        raise ValueError("SHA-256 del archivo no coincide con el snapshot")
    return m, archivo


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--salida", required=True, help="Directorio NUEVO fuera de Git")
    p.add_argument("--snapshot-id", required=True)
    a = p.parse_args()
    cliente = None
    try:
        cliente, c = conectar()
        print(json.dumps(extraer(c, a.salida, a.snapshot_id), ensure_ascii=False, indent=2))
    except (ValueError, OSError) as exc:
        p.exit(2, f"Extracción no completada ({type(exc).__name__}); revise configuración y directorio nuevo.\n")
    finally:
        if cliente:
            cliente.close()


if __name__ == "__main__":
    main()
