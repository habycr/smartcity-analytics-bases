# Evidencia del bloque A: S04 y S06

Fecha: 29 de noviembre de 2026, America/Costa_Rica.
Rama: `feature/sprint2-spark-consultas`.
Base real: `9b221ea6c9cde1963a8253da5d61e5136c4535e7`.
Ejecución: `javier-bloque-a-20261129`.

## Entorno e integridad

Ubuntu 24.04.2 LTS x86_64; Python 3.12.3;
`/tmp/smartcity-spark-venv/bin/python`; PySpark 4.0.1, Py4J 0.10.9.9;
Temurin Java 17.0.21+9 en `/tmp/smartcity-jdk17`.
Pruebas: `local[2]`, UTC, TIMESTAMP_LTZ, ANSI=true, shuffle=2, UI deshabilitada.
Se reutilizó el entorno aislado, sin cambios globales ni nuevas dependencias.
`pip check` devolvió `No broken requirements found`.

La rama ya estaba seleccionada, sin diferencias rastreadas ni staging previo.
Se conservaron las tres imágenes sin seguimiento de `docs/informe_sprint1/figuras/`.
Se guardaron hashes de 117 archivos fuera del alcance para comprobar integridad.
No se encontraron AGENTS.md aplicables ni `docs/contrato_sprint2.md`.
La propuesta de entrada vigente sigue pendiente de coordinación con Edward/Dylan.
Se revisaron el enunciado, la división y los contratos existentes; no hubo
discrepancias que alteraran estas consultas. S01/S03 y sus pruebas/evidencias
históricas no se modificaron, ni se usó el worktree de defensa.

## Datos y semántica

- Muestra S01 histórica: 8 filas, enteramente sintéticas, conservadas.
- `correlacion_tendencias_sinteticas.jsonl`: 8 filas nuevas, enteramente
  sintéticas, fuente `SIMULACION analitica Javier v1`, IDs `DEMO-`.
  Cuatro períodos observados (días 1,2,3,5 de enero de 2025), X=1,2,3,4;
  Y=2,4,6,8. SHA-256:
  `f012fed7ff9638a3bfec65c1aad86978f09d15c348d32076a5b79b6ff507ff7e`.
- Fixtures en memoria pequeñas y deterministas para casos matemáticos,
  ausencias, duplicados, unidades, fuentes y naturaleza. Las etiquetas False
  solo prueban escenarios artificiales, no observaciones reales.

S04 empareja medias por zona/período/fuente/naturaleza, tras exigir unidad/tipo
coherentes. Media y centrado decimales, Pearson nativo double. Mínimo operativo
3 pares (configurable >=2), constantes/ausencias/insuficiencia devuelven NULL
con estado y cobertura. S06 utiliza lag y ventanas de medias periódicas, sin
cruzar huecos calendario para variaciones o media móvil completa. Porcentajes
con base cero son NULL. Fórmulas/esquemas: [analisis_spark.md](../../docs/analisis_spark.md).

## Comandos y resultados

Desde la raíz, con:

```bash
export JAVA_HOME=/tmp/smartcity-jdk17
export PYSPARK_PYTHON=/tmp/smartcity-spark-venv/bin/python
export SPARK_LOCAL_IP=127.0.0.1
```

Referencia previa ejecutada antes de modificar archivos:

```bash
/tmp/smartcity-spark-venv/bin/python -m unittest discover -s spark/pruebas -p 'test_*.py' -v
```

**52 pruebas, OK, código 0, 37.322 s.** Log:
`/tmp/smartcity-integral-baseline.log`.

Se registraron y corrigieron dos fallos durante el desarrollo:

1. Un paréntesis sin cerrar en S06: compileall terminó con código 1. El
   primer discover ya iniciado terminó con código 1: `Ran 21 tests`, incluyendo
   18 S01 y tres `_FailedTest` por importación. No se acreditaron los módulos
   que no importaron. Log: `/tmp/smartcity-bloque-a-tests.log`.
2. Tras corregir la sintaxis: `Ran 89 tests in 141.560s`, código 1, dos errores
   en los subcasos de series constantes de S04. ANSI detectó división por cero
   dentro de `corr`; poner NULL después del agregado no bastaba.
   Log: `/tmp/smartcity-bloque-a-tests-v2.log`.

La corrección comprueba muestra y dispersión mediante ventanas antes de
aportar valores al agregado corr. No desactiva ANSI ni modifica expectativas.
La prueba afectada se volvió a ejecutar:

```bash
/tmp/smartcity-spark-venv/bin/python -m unittest \
  spark.pruebas.test_s04.CorrelacionTest.test_constantes_no_se_sustituyen_por_cero -v
```

**1 prueba, OK, código 0, 16.549 s**, con los dos subcasos constantes.
Log: `/tmp/smartcity-bloque-a-constantes.log`.

Validación final con el mismo comando discover: **89 pruebas, OK, código 0,
172.933 s**. Log: `/tmp/smartcity-bloque-a-tests-v3.log`.

| Consulta / pruebas | Ejecutadas | PASS | FAIL | SKIP | BLOCKED |
|---|---:|---:|---:|---:|---:|
| S01 | 18 | 18 | 0 | 0 | 0 |
| S03 y sus argumentos CLI históricos | 34 | 34 | 0 | 0 | 0 |
| S04 y nuevos argumentos CLI | 20 | 20 | 0 | 0 | 0 |
| S06 | 17 | 17 | 0 | 0 | 0 |

CLI real, con las mismas variables de entorno:

```bash
/tmp/smartcity-spark-venv/bin/python -m spark.cli --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S03 --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S04 --entrada spark/datos_muestra/correlacion_tendencias_sinteticas.jsonl --formato jsonl --variable-x pm25 --variable-y pm10
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S06 --entrada spark/datos_muestra/correlacion_tendencias_sinteticas.jsonl --formato jsonl --variable pm25 --ventana-periodos 3
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S04 --entrada spark/datos_muestra/correlacion_tendencias_sinteticas.jsonl --formato jsonl --variable-x pm25 --variable-y pm10 --desde 2025-01-01T00:00:00Z --hasta 2025-01-04T00:00:00Z --zona-id DEMO-Z1 --datos sinteticos
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S04 --entrada spark/datos_muestra/correlacion_tendencias_sinteticas.jsonl --formato jsonl
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S03 --entrada spark/datos_muestra/correlacion_tendencias_sinteticas.jsonl --formato jsonl --ventana-periodos 3
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S06 --entrada spark/datos_muestra/correlacion_tendencias_sinteticas.jsonl --formato jsonl --ventana-periodos 0
```

Los cinco primeros terminaron con código 0 y tablas verificadas: S01
SA=3/SB=3/SC=2; S03 cuatro grupos; S04 cuatro pares/r=1; S06 medias móviles
NULL,NULL,2,NULL; S04 filtrada tres pares/r=1. Los tres restantes devolvieron
el código esperado 2 y el mensaje correspondiente (faltan variables S04,
opción no aplicable a S03, ventana no positiva). No se consideró un código
de error por sí solo como aprobación: se verificó el motivo del rechazo.
Logs: `/tmp/smartcity-A-cli-<caso>.log`, resultados y duraciones en
`/tmp/smartcity-A-cli-resultados.json`; arnés en `/tmp/smartcity-bloque-a-cli.py`.

Se inspeccionó `explain(mode="formatted")` y el esquema sobre la muestra nueva.
S04: SortMergeJoin FullOuter para cobertura, BroadcastHashJoin LeftOuter e
Inner para resumen/pares, agregaciones parciales/finales, ventanas, exchanges
y ordenamiento. S06: HashAggregate, ventanas lag/rowsBetween/cobertura,
exchanges y sort. No se observaron BatchEvalPython ni ArrowEvalPython.
Planes externos: `/tmp/smartcity-A-plan-S04.log` y `...-S06.log`.
Los shuffles/joins y las lecturas repetidas de una entrada no persistida son
costes pendientes de medir; esta inspección no acredita escalabilidad.

También se ejecutaron con código 0, después de las correcciones:

```bash
/tmp/smartcity-spark-venv/bin/python -m compileall -q spark
/tmp/smartcity-spark-venv/bin/python -m spark.cli --help
/tmp/smartcity-spark-venv/bin/python -m pip check
git diff --check
```

Se revisaron los nueve archivos del bloque y se prepararon por rutas explícitas;
ninguna imagen ni módulo protegido forma parte del commit.

## Advertencias y límites

Se observaron los avisos de módulo Java incubador, biblioteca nativa Hadoop
ausente y ResourceWarning de sockets PySpark; no se ocultaron. Se autorizaron
los sockets locales necesarios para el gateway, sin servicios de bases de datos.
Logs grandes y planes permanecen en `/tmp`, fuera de Git.
No se ejecutó un millón de registros, infraestructura multinodo, dashboard,
conectores ni benchmark global. Correlación no es causalidad, y la tendencia
histórica no es una predicción validada. Fuentes, calidad y cobertura reales
dependen de Edward; infraestructura de Dylan; presentación y publicación de Fabio.
