# Evidencia J3 — 30 de noviembre de 2026

Rama `feature/sprint2-spark-consultas`, partida
`8a501db1b01c665dfe90c295f834c5ce2e991bbd`.
El árbol inicialmente limpio estaba en `feature/sprint1-mongo-consultas`
(`dc5d89194a6df87157b2af77c28ba5a54d857161`); se inspeccionó y se cambió a la
rama obligatoria existente. Fetch confirmó el HEAD remoto indicado y
origin/development `8dfeb24df72f3f934b2afa76fe38ac37748b0fce`. Sin cambios ajenos
rastreados ni archivos ajenos sin seguimiento en esta ejecución. No se tocó el
worktree de defensa. No se encontraron AGENTS.md aplicables.

## Auditoría previa y límites

Se revisaron los seis módulos y pruebas, contrato/entrada/CLI Spark, contratos
Mongo/PostgreSQL, carga e índices Mongo, requirements y .gitignore. No existe
`docs/contrato_sprint2.md`, ni curated de Edward, ni módulos hadoop/infra/etl/app.
Los CSV históricos y muestras no se modificaron. Los hashes de las seis
consultas, contrato, entrada y pruebas históricas permanecen idénticos.

Se abrió mediante pdftotext el enunciado oficial (28 páginas) y
`Division_Sprint2_SmartCity.pdf` (11 páginas). No se encontró el PDF
`Rubrica_SmartCity_Analytics_CE3101_261130_023234.pdf` en Documentos, Descargas ni
los adjuntos locales inspeccionados: se usa su transcripción del usuario.
Enunciado pp. 6/7: dos fuentes y 100 MB; p. 26: 100.000 PG, 500.000 Mongo y
1.000.000 procesados Spark. Enunciado p. 16 incluye diez elementos (S10 reporte);
la rúbrica transcrita nueve consultas y la división asigna S10 a Fabio.
La rúbrica anterior del enunciado p. 28 sí muestra puntos; no se trasladan a
la nueva rúbrica transcrita ni se inventan ponderaciones o nota.

| Recurso | Disponible | Verificado | Limitación |
|---|---|---|---|
| Spark | Sí, entorno temporal reconstruido | 4.0.1, Python 3.12.3, Java Temurin 17.0.21+9; acciones reales | local[2], un equipo, no clúster multinodo |
| MongoDB | Sí | ping, server 8.0.34, bases/colecciones/tipos/índices y agregados | solo lectura sobre bases reales; sin snapshot transaccional |
| PostgreSQL | Servicio sí; acceso no | pg_isready TCP acepta; psql rechaza rol javier inexistente | no se enumeraron bases ni tablas; mediciones de Fabio bloqueadas |
| HDFS/Hive | No localizado | herramientas ausentes; sin implementación en repo ni evidencia de dos nodos | Dylan debe aportar despliegue y cinco consultas |
| Dataset curated | No | búsqueda local sin Parquet/curated; contrato común ausente | la extracción experimental no reemplaza ETL Edward |
| Dos fuentes independientes | No acreditadas | EPA más DEMO sintético en la población medida | DEMO no es segunda fuente real independiente |
| Volumen | Sí para Mongo y este procesamiento Spark | 500.000 integración; 1.000.008 demo1M; JSONL 341.318.548 bytes | PG actual no verificado; calidad de fuentes por Edward |

Recursos: Ubuntu 24.04.2 x86_64, ocho CPU lógicas y aproximadamente 15 GiB RAM.
Modelo CPU y memoria disponibles exactos por ejecución en los registros JSON.
PyMongo 4.19.0, dnspython 2.9.2, Py4J 0.10.9.9; dependencias separadas de sprint 1.
No hubo instalaciones globales, arranque de servicios ni cambios de índices.

## Población realmente procesada

`smartcity_demo_1M.lecturas`: 1.000.008 documentos exactos; un millón etiquetado
EPA AQS hourly 2025, sintetico=false, pm25, y ocho DEMO sintéticos. La procedencia
EPA conserva parámetro 88101, POC y unidad LC; no se verificó cada observación
contra el ZIP original. No se encontraron claves repetidas
(sensor,variable,fecha,fuente) entre los documentos reales en la auditoría.
Intervalo: 2025-01-01T06:00:00Z a 2026-01-01T08:00:00Z. Esos pocos instantes de
enero 2026 no acreditan cobertura de dos años comparable para S09.

Tamaño BSON lógico 384.821.708 bytes; almacenamiento Mongo 81.899.520 bytes.
La extracción JSONL sin compresión mide **341.318.548 bytes**, diferente del
almacenamiento comprimido. SHA-256:
`48a7378ee92523a41b1ba21e7e91210161f3b9794e6face8662a193eb67d30f9`.
Snapshot `mongo-demo1m-20261130`; manifiesto versionado en
[resultados/j3-20261130/snapshot.json](resultados/j3-20261130/snapshot.json).
Solo manifiesto, planes, registros y evidencias pequeñas están en Git; las
1.000.008 filas quedan en `/tmp/smartcity-j3-snapshot-1m/datos.jsonl`.

Cada una de doce mediciones Spark leyó/validó/materializó 1.000.008 filas y
materializó todos los campos de la salida, sin collect de población. No se
suman las relecturas para fingir más observaciones únicas. S01 produjo **129**
sensores; S03 produjo **39.644** grupos diarios. Las seis ejecuciones Mongo
agotaron sus cursores de esos mismos resultados. Huellas completas coinciden
para ambos motores y variantes; seis comparaciones EQUIVALENTE, código 0.

## Mediciones reales

Tres repeticiones por fila. Segundos del pipeline completo; los costes
internos difieren entre motores: NO interpretar como speedup puro de motor.

| Motor | Caso | Variante | Mínimo | Mediana | Máximo | Media | Desv. poblacional |
|---|---|---|---:|---:|---:|---:|---:|
| Spark | sensores | base | 9.157267 | 9.330633 | 11.148955 | 9.878952 | 0.900813 |
| Spark | sensores | shuffle2 | 8.964758 | 9.690346 | 9.698698 | 9.451267 | 0.344031 |
| Spark | diaria | base | 9.951298 | 9.960877 | 10.835771 | 10.249316 | 0.414705 |
| Spark | diaria | shuffle2 | 9.840820 | 10.012074 | 10.015267 | 9.956054 | 0.081493 |
| MongoDB | sensores | indices_existentes | 0.279533 | 0.293844 | 0.301723 | 0.291700 | 0.009185 |
| MongoDB | diaria | indices_existentes | 5.342021 | 5.342760 | 5.420438 | 5.368406 | 0.036793 |

Registros individuales y fases: [spark.json](resultados/j3-20261130/spark.json),
[mongo.json](resultados/j3-20261130/mongo.json). Estadísticas y equivalencia:
[comparacion.json](resultados/j3-20261130/comparacion.json). Planes de cada
repetición en `resultados/j3-20261130/planes/` y sus rutas en cada registro.
Solo se normalizaron espacios finales/líneas vacías de los planes textuales
para cumplir diff --check; no se cambió su contenido lógico.

Spark base shuffle=8, variante shuffle=2, AQE=false en ambas, local[2].
La mediana de procesamiento baja ligeramente, pero **no mejora la mediana del
tiempo total** en ninguno de los dos casos. Las medias totales son menores en
shuffle2, con n=3 y dispersión distinta: no hay evidencia de una mejora robusta
ni razón para cambiar los algoritmos originales. Se conserva como variante
experimental, no se cambia la configuración predeterminada de las consultas.

Mongo conserva solo su índice _id_ en esta colección; el agregado recorre la
población. No se alteraron índices ni se inventó una variante optimizada.
Sus fases individuales son NULL: total incluye agregación/red/normalización/
huella/escritura. Spark total incluye parseo/validación y cachés intermedias;
huellas/planes quedan fuera. Todas son ejecuciones calientes/no controladas;
JVM excluida, cachés SO y servidor no vaciadas. Estas diferencias impiden
atribuir los totales exclusivamente al motor o extrapolar a un clúster.

## Pruebas y comandos efectivamente ejecutados

Desde la raíz, JAVA_HOME=/tmp/smartcity-jdk17,
PYSPARK_PYTHON=/tmp/smartcity-spark-venv/bin/python, SPARK_LOCAL_IP=127.0.0.1.

```bash
/tmp/smartcity-spark-venv/bin/python -m unittest discover -s spark/pruebas -p 'test_*.py' -v
MONGO_URI=mongodb://127.0.0.1:27017 SMARTCITY_BENCH_TEST_DB=smartcity_bench_test_j3_20261130 \
 /tmp/smartcity-spark-venv/bin/python -m unittest discover -s benchmarks/pruebas -p 'test_*.py' -v
```

- Baseline anterior a cambios: **122 tests / 181.689 s / OK / exit 0**;
  `/tmp/smartcity-j3-baseline.log`.
- Primera prueba J3: **22 tests / 38.760 s / OK / exit 0**.
- J3 ampliado con HALF_UP y orden Mongo: **24 tests / 37.987 s / OK / exit 0**;
  [log conservado](resultados/j3-20261130/pruebas-j3.txt).
- Revalidación de contrato tras ampliar metadatos CPU: **13 tests / 0.525 s /
  OK / exit 0**. No hubo fallos funcionales en estas ejecuciones.
- Mongo real habilitado: sin SKIP. Una conexión a puerto cerrado se rechazó
  intencionalmente y se comprobó que el error no expusiera credenciales.
- CLI --help, compileall, pip check y diff --check: exit 0.

```bash
export MONGO_URI=mongodb://127.0.0.1:27017
export SMARTCITY_BENCH_DB=smartcity_demo_1M
/tmp/smartcity-spark-venv/bin/python -m benchmarks.snapshot \
 --salida /tmp/smartcity-j3-snapshot-1m --snapshot-id mongo-demo1m-20261130
/tmp/smartcity-spark-venv/bin/python -m benchmarks.ejecutar_spark \
 --snapshot /tmp/smartcity-j3-snapshot-1m/snapshot.json --salida /tmp/smartcity-j3-spark-1m --repeticiones 3
/tmp/smartcity-spark-venv/bin/python -m benchmarks.ejecutar_mongo \
 --snapshot /tmp/smartcity-j3-snapshot-1m/snapshot.json --salida /tmp/smartcity-j3-mongo-1m --repeticiones 3
/tmp/smartcity-spark-venv/bin/python -m benchmarks.comparar \
 /tmp/smartcity-j3-spark-1m/registros.json /tmp/smartcity-j3-mongo-1m/registros.json \
 --salida /tmp/smartcity-j3-comparacion-1m.json
```

Todos exit 0. Reproducir con directorios/snapshot-id nuevos para no sobrescribir.
Advertencias reales: incubator vector, biblioteca Hadoop nativa ausente (usa
clases Java), ResourceWarning de sockets PySpark en pruebas; pip avisó de caché
no escribible y pudo instalar sin ella. No se interpretan como validación HDFS.

## Pendientes externos

Fabio: acceso/mediciones PostgreSQL y dashboard. Dylan: Hive, dos nodos HDFS y
mediciones equivalentes. Edward: curated aprobado, segunda fuente independiente,
calidad, revisión del snapshot y cobertura temporal real. El banco J3 funciona
con muestras/servicio real disponible, pero no completa la comparación
experimental de cuatro motores ni la rúbrica global.
