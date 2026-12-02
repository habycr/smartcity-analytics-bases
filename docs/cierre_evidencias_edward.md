# SmartCity Analytics — Cierre técnico de fuentes, ETL y MongoDB

**Fecha:** 1 de diciembre de 2026 (Costa Rica).

**Rama:** `feature/sprint2-etl`. **Commit técnico publicado:** `e920e01`.

**Snapshot:** `edward_s2_final_v1`. **Base documental:** `smartcity_defensa`.

## 1. Fuentes y cobertura (E1)

Se incorporaron dos fuentes independientes: EPA AQS AirData (PM2.5 y PM10, 2025) y NOAA ISD Global Hourly (estación 72503014732, 2024–2025, temperatura y humedad derivada). Se agregó un escenario sintético reproducible con semilla 506 y 30 días por año para complementar movilidad, ambiente y energía. Se preservaron las marcas de origen y naturaleza. Los eventos, alertas e incidentes son demostrativos, no sucesos oficiales. La estación NOAA no representa todas las zonas EPA; la correlación S04 se limita al escenario simulado. Las condiciones originales de PM2.5 (LC) y PM10 (25 °C) no se convierten entre sí. Consultar `docs/fuentes.md` y los manifiestos para la procedencia y las condiciones de uso.

| Archivo original disponible | Bytes |
|---|---:|
| hourly_88101_2025.zip | 68.558.274 |
| hourly_81102_2025.zip | 32.960.250 |
| NOAA 2024 | 7.965.128 |
| NOAA 2025 | 5.226.469 |
| Total | 114.710.121 |

Los archivos `aqs_sites.zip` y `aqs_monitors.zip` no estaban presentes en el equipo de ejecución. Se empleó el catálogo CSV del repositorio. No afirmar que se reprodujo su construcción desde cero. Los archivos originales se conservan fuera de Git.

## 2. Ingestión y calidad (E2–E3)

MongoDB almacenó 2.000.000 lecturas EPA (1.000.000 por variable), 10 eventos, 10 alertas y 3 incidentes. La exportación JSONL se efectuó mediante `etl.export_mongo`; la fuente adicional se generó mediante `etl.fuentes`. El ETL local Spark 4.0.1 se ejecutó con `local[8]`, Java 17, Windows y aproximadamente 31,8 GB RAM disponibles como capacidad instalada. La ejecución tardó 356,967 s. Se procesaron 2.434.514.175 bytes RAW lógicos, con SHA-256 local verificado en ambas entradas.

| Colección | Entrada | Aceptados | Rechazados | Duplicados |
|---|---:|---:|---:|---:|
| Lecturas | 2.071.989 | 2.071.956 | 14 | 19 |
| Eventos | 62 | 62 | 0 | 0 |
| Alertas | 42 | 42 | 0 | 0 |
| Incidentes | 23 | 23 | 0 | 0 |
| Total | 2.072.116 | 2.072.083 | 14 | 19 |

Los 14 rechazos se clasificaron como identificadores en conflicto; las 19 filas restantes fueron duplicadas. Se conservaron 2.000.000 lecturas EPA, 43.156 NOAA y 28.800 sintéticas. No se detectaron condiciones originales mezcladas ni referencias de eventos fuera del snapshot. Parquet de lecturas: 106.324.494 bytes. La reducción de tamaño de las lecturas respecto al JSONL de lecturas (2.434.438.155 bytes) fue aproximadamente 95,63 %. Esta diferencia refleja tanto la representación columnar/comprimida como la proyección de campos y limpieza; no es una comparación aislada de algoritmos de compresión ni incluye las salidas de rechazo y duplicados.

## 3. Consultas y pruebas (E3–E4)

S02 agrupó 62 eventos en 11 filas geográficas y S08 agrupó los mismos 62 eventos en 3 filas de categorías. Las sumas se conciliaron con las entradas. Se ejecutaron adicionalmente S01–S10, incluyendo un perfil de movilidad de 2.880 registros, con estado final COMPLETADO. S10 consolidó las nueve consultas precedentes después de eliminar la creación innecesaria de un DataFrame Python vacío que había coincidido con un fallo de worker en Windows. Los controles acreditan ejecución, conteo y cobertura; la interpretación analítica y la interfaz final deben revisarse por sus responsables.

Las diez consultas MongoDB Q01–Q10 devolvieron PASS contra `smartcity_defensa`. Se ejecutó `python -m unittest discover -s tests/spark -p "test_edward.py" -v`: 5 pruebas aprobadas en 29,898 s, sin fallos ni omisiones. Se comprobaron fixture y hash, contrato Mongo, normalización NOAA, simulación determinista, limpieza, S02/S08 y rechazo de sobrescritura. Se observaron advertencias de recursos de sockets sin fallo de la suite.

Dos exportaciones consecutivas de 1.000 lecturas (509 PM2.5 y 491 PM10) y las tres colecciones restantes produjeron SHA-256 iguales para cada JSONL. Esto acredita reproducibilidad de la muestra con base estable; no prueba aislamiento transaccional ni una recarga completa idempotente. La carga previa de PM2.5 reconoció 500 documentos existentes y añadió 999.500, sin duplicar los existentes. Las evidencias detalladas se conservan en el paquete externo.

## 4. Transferencia y evidencias

El respaldo se realizó con MongoDB Database Tools 100.20.0 (`mongodump --gzip --archive`), con 2.000.023 documentos reportados. Los archivos fueron generados y sus hashes calculados en Windows. La recepción, extracción y restauración deberán verificarse en Ubuntu.

| Archivo | Bytes | SHA-256 |
|---|---:|---|
| smartcity_datos_final_v1.tar.gz | 384.182.001 | `51d7bbc9cb1104f2ab1e12a2a08092869846cb6f539527ff8751fdf799c1b082` |
| smartcity_mongo_final.archive.gz | 71.000.445 | `6c3dca48cb55f0c60d14c3f25b39cf835c59297d5e0c8875b7003387cf60dc51` |

Evidencias dentro del paquete: `raw_mongo/manifiesto.json`, `raw_extra/manifiesto.json`, `etl_local/calidad.json`, `runs_final_v1/cierre.json`, `runs_final_v1/aprobados.json`, `mongo_q01_q10.json`, `tamanos_originales.json` y los dos manifiestos de la carpeta `repro_mongo_*`. Los datos masivos y el respaldo no se incluyen en Git.

## 5. Integración pendiente y límites

La infraestructura Hadoop/Hive y sus pruebas anteriores fueron incorporadas mediante el merge `500610e`, incluyendo las correcciones de compatibilidad de Javier. Queda verificar en Ubuntu la transferencia RAW y CSV PostgreSQL a HDFS, la lectura directa desde HDFS con Spark, publicación curated, consultas H01–H05 y recuperación. No atribuir al ETL local una ejecución distribuida multinodo. Las pruebas finales de PostgreSQL y del dashboard corresponden a la integración grupal coordinada por Fabio, y la matriz experimental a Javier. Las validaciones finales y el benchmark comparable no se presentan como ejecutados en esta evidencia. La guía de traspaso detalla los comandos para continuar.

## 6. Aporte al documento de atributos (propuesta para revisión del equipo)

**Aprendizaje continuo (AC).** Durante la implementación se aplicaron estrategias de aprendizaje autónomo mediante documentación técnica, pruebas pequeñas y diagnóstico de errores del entorno Windows. El equipo adaptó la descarga meteorológica, verificó esquemas y resolvió un fallo de publicación Spark, conservando los resultados anteriores. El aporte social consiste en facilitar análisis urbanos reproducibles y distinguir observaciones reales de simulaciones para reducir interpretaciones engañosas. Como retroalimentación, se identificó la necesidad de establecer versiones, contratos de intercambio, pruebas de integración y documentación portable desde el inicio.

**Análisis financiero (AF).** La decisión de conservar RAW para auditoría y utilizar Parquet para consumo analítico permite evaluar compromisos entre capacidad, tiempo y trazabilidad. En la ejecución local, el Parquet de lecturas ocupó aproximadamente 106 MB frente a 2,43 GB de JSONL de lecturas; el respaldo y el paquete de traslado suman aproximadamente 455 MB comprimidos. HDFS con replicación dos añade coste de almacenamiento a cambio de redundancia entre nodos lógicos. El impacto social esperado es facilitar sistemas de análisis urbano sostenibles mediante un uso razonado de infraestructura. Como retroalimentación, se propone medir coste de almacenamiento, tiempo de procesamiento y recursos en condiciones equivalentes antes de recomendar escalamiento. No se estimó un coste monetario real ni se acreditó tolerancia a fallos físicos con esta ejecución local.
