# Evidencia J4 — 30/11/2026

Rama `feature/sprint2-spark-consultas`; base del bloque J4
`6ab17d66944f9ef0b3356d2cadba428c42ea4414` (J3).
Ubuntu 24.04.2, Python 3.12.3, Spark 4.0.1, Temurin Java 17.0.21+9.
Entorno privado `/tmp/smartcity-spark-venv`, JAVA_HOME=/tmp/smartcity-jdk17,
PYSPARK_PYTHON=/tmp/smartcity-spark-venv/bin/python, SPARK_LOCAL_IP=127.0.0.1.
Sin dependencias nuevas respecto a J3 ni instalaciones globales.

## Qué se verificó

`publicacion.py` escribe Parquet distribuido y después JSONL desde él,
reserva exclusivamente SALIDA/run_id y publica manifiesto COMPLETADO solo al
terminar. El lector valida manifiesto, tipos, conteo y representaciones JSONL
antes de convertir. Decimal viaja como texto exacto, timestamps UTC con seis
microsegundos y NULL explícito. No modifica BD ni reemplaza a Fabio.

`exportar.py` reutiliza parser, validaciones y despacho extraídos mínimamente de
`cli.py`. S01 sigue predeterminada; límites, filtros y firmas públicas de las
seis consultas se conservan. No se modificaron algoritmos, entrada, contrato,
fixtures ni evidencias históricas; hashes protegidos idénticos. El exportador
no limita filas y no acepta --limite.

Se probaron las seis consultas en ambos formatos, con relectura y comparación
de valores (exceptAll en ambos sentidos), esquemas, conteos, null, timestamp
microsegundo, decimal grande, vacíos de todas las consultas, fallo intermedio
inyectado, manifiesto fallido, rutas/IDs inválidos, sobrescritura, reproducción
y separación de ejecuciones. La prueba de fallo inyecta únicamente el error
de la segunda escritura; el cálculo analítico y el Parquet son Spark reales.
El lector rechaza además JSONL alterado con exceso de precisión o fecha sin UTC.

La integración automatizada prueba JSONL→contrato→consulta→Parquet/JSONL→lector
y Parquet→contrato→consulta→ambas salidas. Entrada sin columna requerida no
produce publicación. Metadatos conservan parámetros efectivos y filtros.

## Pruebas ejecutadas, sin inferir PASS

```bash
/tmp/smartcity-spark-venv/bin/python -m unittest discover -s spark/pruebas -p 'test_*publicacion*.py' -v
/tmp/smartcity-spark-venv/bin/python -m unittest discover -s spark/pruebas -p 'test_exportar.py' -v
/tmp/smartcity-spark-venv/bin/python -m unittest discover -s spark/pruebas -p 'test_*.py' -v
```

- Primera versión de publicación: **9 tests, 37.290 s, OK, exit 0**;
  `/tmp/smartcity-j4-publicacion.log`.
- Exportación/parser/integración: **6 tests, 12.262 s, OK, exit 0**;
  `/tmp/smartcity-j4-exportar.log`.
- Tras reforzar validación y añadir el caso de JSONL alterado: **138 tests,
  211.617 s, OK, exit 0, 0 SKIP**; `/tmp/smartcity-j4-regresion-final.log`.
  Incluye las 122 pruebas históricas más 16 nuevas (10 publicación + 6 exportar).
- Regresión adicional J3 con Mongo real habilitado: **24 tests, 68.209 s,
  OK, exit 0, 0 SKIP**; `/tmp/smartcity-j3-regresion-final.log`.
- Total de métodos en ambas baterías: **162 aprobados**, sin fallos pendientes.
  Resúmenes y SHA-256 de logs: [regresiones.json](evidencias_j4/regresiones.json).
- compileall de spark/benchmarks, ambas CLI --help, pip check, diff --check:
  exit 0. Pip avisó de caché no escribible; pip check no encontró dependencias rotas.

## Procesos CLI reales y lectura independiente

Se invocó `python -m spark.exportar` en procesos independientes, no solo el
parser. Master local[2], UI deshabilitada y shuffle=2 mediante
`PYSPARK_SUBMIT_ARGS='--conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=2 pyspark-shell'`.
Mismos flags que los seis ejemplos de
[integracion_fabio_spark.md](../../docs/integracion_fabio_spark.md), salida real
`/tmp/smartcity-j4-cli`, run_id `cli-S01`…`cli-S09`. S01 usa ocho filas históricas;
las otras consultas usan `anual_anomalias_sinteticas.jsonl`, 23 filas artificiales.
Los parámetros específicos fueron S04 pm25/pm10, S06 ventana3, S07 umbral3,
S09 años2025/2026. Todos exit 0.

| Caso | Filas de salida | Valores comprobados en Parquet y JSONL |
|---|---:|---|
| S01 | 3 | sensores A/B/C: 3/3/2 |
| S03 | 13 | pm25 fuente anual, enero1 2025: media1 |
| S04 | 2 | serie calculada r1, seis pares; otra con variable ausente |
| S06 | 13 | pm25 anual enero3 2025: móvil2 |
| S07 | 23 | un candidato del grupo artificial de once |
| S09 | 3 | pm25 comparable: media2/4 y100%, cobertura parcial |
| S03 experimental de volumen | 39.644 | suma de cantidad_lecturas=1.000.008; de ellas1.000.000 etiquetadas reales |

Comando exacto de la publicación de volumen, también exit 0:

```bash
/tmp/smartcity-spark-venv/bin/python -m spark.exportar --consulta S03 \
 --entrada /tmp/smartcity-j3-snapshot-1m/datos.jsonl --formato jsonl \
 --salida /tmp/smartcity-j4-cli --run-id real-S03 --snapshot-id mongo-demo1m-20261130
```

El snapshot y hash son los de J3; no se afirma que sea curated aprobado de
Edward. Se ejecutó consulta y escritura completa; otra sesión independiente
leyó ambos formatos y comprobó sus valores, conteo y manifiesto. No se suman
relecturas como nuevas observaciones. No se midió este proceso como benchmark.

Rechazos esperados, todos **exit 2**: S04 sin variables; run_id ../fuera;
reutilizar cli-S01; granularidad para S07. No se sobrescribieron resultados.
Resumen comprobado: [cli.json](evidencias_j4/cli.json); siete manifiestos reales
en `evidencias_j4/*-manifiesto.json`. No se agregaron datos grandes a Git.

Hubo dos intentos auxiliares fallidos por **ModuleNotFoundError: spark** al
invocar verificadores guardados en /tmp sin PYTHONPATH: uno antes de leer las
siete publicaciones y otro al ejecutar el bloque de defensa extraído a archivo.
No fueron fallos de consultas/exportaciones. Se corrigió la invocación con
`PYTHONPATH="$PWD"`; se repitió solo la lectura, sin sobrescribir ni repetir
exportaciones. Los dos verificadores finales terminaron exit 0 y comprobaron
valores. Logs originales y corregidos locales:
`/tmp/smartcity-j4-cli-validar.log`, `/tmp/smartcity-j4-cli-lectura.log`,
`/tmp/smartcity-defensa-demo.log`, `/tmp/smartcity-defensa-demo-final.log`.
No se atribuye PASS a esos intentos fallidos.

## Qué sigue pendiente

Propuesta de contrato/salidas aún sin aprobación del equipo; curated de Edward
ausente. Fabio debe integrar almacenamiento/adaptador/gráficos/filtros y probar
consumo real. Dylan debe coordinar rutas HDFS/versiones; este publicador local
no escribe HDFS ni valida multinodo. No hay interfaz implementada ni cuatro
conexiones demostradas por exportar archivos.

Advertencias reales de Spark: vector incubator, biblioteca Hadoop nativa
ausente (usa Java) y ResourceWarning de sockets PySpark en pruebas. No alteran
los resultados comprobados ni acreditan infraestructura Hadoop.
