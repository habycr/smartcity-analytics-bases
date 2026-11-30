"""Valida aportes, equivalencia y estadísticas; nunca inventa motores faltantes."""
import argparse
import json
from itertools import combinations
from pathlib import Path

from benchmarks.contrato_resultados import escribir_json, resumir, validar_registro
from benchmarks.semantica import canonico


def comparar(registros):
    if not registros:
        raise ValueError("No hay mediciones")
    grupos = {}
    for r in registros:
        validar_registro(r)
        if r["estado"] != "OK":
            continue
        k = (r["tecnologia"], r["consulta"], r["variante"], r["snapshot_id"], canonico(r["filtros"]))
        grupos.setdefault(k, []).append(r)
    resumenes = []
    for k, filas in grupos.items():
        if len({r["repeticion"] for r in filas}) != len(filas):
            raise ValueError("Repeticiones duplicadas en un grupo")
        ref = filas[0]
        if any(r["huella_entrada"] != ref["huella_entrada"] or r["huella_resultado"] != ref["huella_resultado"]
               or r["alcance_medicion"] != ref["alcance_medicion"] or r["configuracion"] != ref["configuracion"] for r in filas):
            raise ValueError("Grupo experimental inconsistente")
        resumenes.append({"tecnologia": k[0], "consulta": k[1], "variante": k[2], "snapshot_id": k[3],
            "filtros": ref["filtros"], "registros_entrada": ref["registros_entrada"],
            "cantidad_resultados": ref["cantidad_resultados"],
            "fases_segundos": {fase: resumir([r["segundos"][fase] for r in filas])
                for fase in ref["segundos"] if all(r["segundos"][fase] is not None for r in filas)},
            "repeticiones_suficientes": len(filas) >= 3})
    comparaciones = []
    for (_, a), (_, b) in combinations(grupos.items(), 2):
        x, y = a[0], b[0]
        if x["consulta"] != y["consulta"]:
            continue
        poblacion = (x["snapshot_id"] == y["snapshot_id"] and x["huella_entrada"] == y["huella_entrada"]
                     and x["filtros"] == y["filtros"])
        resultados = x["huella_resultado"] == y["huella_resultado"]
        estado = "EQUIVALENTE" if poblacion and resultados else "RESULTADOS_DISTINTOS" if poblacion else "NO_COMPARABLE"
        comparaciones.append({"consulta": x["consulta"],
            "a": [x["tecnologia"], x["variante"]], "b": [y["tecnologia"], y["variante"]],
            "estado": estado, "poblacion_equivalente": poblacion, "resultado_equivalente": resultados if poblacion else None,
            "limite": "Equivalencia semántica; totales de pipelines incluyen costes distintos. No se calcula ranking de motores."})
    return {"version": "smartcity.comparacion.v1", "resumenes": resumenes, "comparaciones": comparaciones,
            "tecnologias_sin_mediciones": sorted(set(("Spark", "MongoDB", "PostgreSQL", "Hive")) - {r["tecnologia"] for r in resumenes})}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("registros", nargs="+")
    p.add_argument("--salida", required=True)
    a = p.parse_args()
    try:
        filas = []
        for ruta in a.registros:
            valor = json.loads(Path(ruta).read_text(encoding="utf-8"))
            filas.extend(valor if isinstance(valor, list) else [valor])
        resultado = comparar(filas)
        escribir_json(a.salida, resultado)
        print(json.dumps(resultado, ensure_ascii=False, indent=2))
        if any(c["estado"] != "EQUIVALENTE" for c in resultado["comparaciones"]):
            p.exit(2, "Hay experimentos no equivalentes o no comparables.\n")
    except (ValueError, OSError) as exc:
        p.exit(2, f"Comparación rechazada ({type(exc).__name__}).\n")


if __name__ == "__main__":
    main()
