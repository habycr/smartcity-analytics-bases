"""Contrato experimental v1, reutilizable por PostgreSQL y Hive."""
import json
import math
import os
import platform
import re
import statistics
from datetime import datetime, timezone
from pathlib import Path

VERSION = "smartcity.benchmark.v1"
TECNOLOGIAS = ("Spark", "MongoDB", "PostgreSQL", "Hive")
CASOS = ("sensores", "diaria")


def identificador(valor):
    if not isinstance(valor, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,99}", valor):
        raise ValueError("Identificador inválido: use 1-100 letras, dígitos, guiones o guiones bajos")
    return valor


def ahora():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def entorno():
    memoria = None
    try:
        memoria = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (ValueError, OSError):
        pass
    return {"python": platform.python_version(), "sistema": platform.platform(),
            "cpu_logicas": os.cpu_count(), "memoria_total_bytes": memoria,
            "cpu_modelo": next((l.split(":", 1)[1].strip() for l in
                Path("/proc/cpuinfo").read_text().splitlines() if l.startswith("model name")), None)
                if Path("/proc/cpuinfo").exists() else None,
            "memoria_disponible_bytes": next((int(l.split()[1]) * 1024 for l in
                Path("/proc/meminfo").read_text().splitlines() if l.startswith("MemAvailable:")), None)
                if Path("/proc/meminfo").exists() else None}


def escribir_json(ruta, objeto):
    with Path(ruta).open("x", encoding="utf-8") as f:
        json.dump(objeto, f, ensure_ascii=False, indent=2, allow_nan=False)
        f.write("\n")


def validar_huella(h):
    if not isinstance(h, dict) or set(h) != {"filas", "sumas_sha256"}:
        raise ValueError("Huella inválida")
    if type(h["filas"]) is not int or h["filas"] < 0:
        raise ValueError("Conteo de huella inválido")
    if (not isinstance(h["sumas_sha256"], list) or len(h["sumas_sha256"]) != 4 or
            any(not isinstance(v, str) or not v.isdigit() for v in h["sumas_sha256"])):
        raise ValueError("Sumas de huella inválidas")


def validar_registro(r):
    if not isinstance(r, dict):
        raise ValueError("El registro debe ser un objeto")
    requeridos = {"version_contrato", "run_id", "tecnologia", "consulta", "variante", "repeticion",
        "fecha_utc", "version_motor", "entorno", "configuracion", "registros_entrada",
        "cantidad_resultados", "snapshot_id", "huella_entrada", "huella_resultado", "filtros",
        "plan", "segundos", "estado", "validacion", "advertencias", "errores", "alcance_medicion"}
    if requeridos - r.keys():
        raise ValueError(f"Faltan métricas: {sorted(requeridos - r.keys())}")
    if r["version_contrato"] != VERSION or r["tecnologia"] not in TECNOLOGIAS or r["consulta"] not in CASOS:
        raise ValueError("Motor, consulta o versión inválidos")
    identificador(r["run_id"])
    identificador(r["snapshot_id"])
    if r["estado"] not in ("OK", "ERROR", "BLOQUEADO", "NO_COMPARABLE"):
        raise ValueError("Estado inválido")
    fecha = datetime.fromisoformat(r["fecha_utc"].replace("Z", "+00:00"))
    if fecha.tzinfo is None or fecha.utcoffset().total_seconds() != 0:
        raise ValueError("La fecha experimental debe ser UTC")
    if type(r["repeticion"]) is not int or r["repeticion"] < 1:
        raise ValueError("Repetición inválida")
    for k in ("registros_entrada", "cantidad_resultados"):
        if type(r[k]) is not int or r[k] < 0:
            raise ValueError(f"Conteo inválido: {k}")
    for k in ("huella_entrada", "huella_resultado"):
        validar_huella(r[k])
    if r["huella_entrada"]["filas"] != r["registros_entrada"] or r["huella_resultado"]["filas"] != r["cantidad_resultados"]:
        raise ValueError("Conteos y huellas inconsistentes")
    if set(r["segundos"]) != {"lectura_validacion", "procesamiento", "escritura", "total"}:
        raise ValueError("Fases de tiempo inválidas")
    for v in r["segundos"].values():
        if v is not None and (type(v) not in (float, int) or not math.isfinite(v) or v < 0):
            raise ValueError("Duración inválida")
    if r["estado"] == "OK" and r["segundos"]["total"] is None:
        raise ValueError("Una ejecución OK necesita tiempo total")
    for k in ("entorno", "configuracion", "filtros", "validacion"):
        if not isinstance(r[k], dict):
            raise ValueError(f"Se requiere un objeto: {k}")
    for k in ("advertencias", "errores"):
        if not isinstance(r[k], list):
            raise ValueError(f"Se requiere una lista: {k}")
    json.dumps(r, allow_nan=False)
    return r


def resumir(valores):
    if not valores or any(type(x) not in (float, int) or not math.isfinite(x) or x < 0 for x in valores):
        raise ValueError("Se requieren duraciones finitas no negativas")
    return {"n": len(valores), "minimo": min(valores), "mediana": statistics.median(valores),
            "maximo": max(valores), "media": statistics.mean(valores),
            "desviacion_poblacional": statistics.pstdev(valores)}
