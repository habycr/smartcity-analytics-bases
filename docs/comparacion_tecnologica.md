# Comparación tecnológica — propuesta J3

Responsable de consolidación: Javier. Aportes cuantitativos PostgreSQL: Fabio;
Hive/Hadoop: Dylan. Integración de fuentes y calidad: Edward. No es un acuerdo
experimental aprobado por todo el equipo. Resultados de Javier y límites en
[RESULTADOS_J3](../benchmarks/RESULTADOS_J3.md); protocolo validable en
[benchmarks/protocolo.md](../benchmarks/protocolo.md).

| Dimensión | PostgreSQL | MongoDB | Hadoop/HDFS + Hive | Apache Spark |
|---|---|---|---|---|
| Modelo/estructura | Relacional; catálogos y mediciones 3FN del repo | Documentos BSON; lecturas y eventos semiestructurados | HDFS almacena archivos; Hive añade tablas/esquema de lectura | DataFrames tipados/SQL sobre archivos o fuentes |
| Procesamiento | SQL transaccional y analítico, CTE y ventanas | Aggregation Framework, filtros y agrupaciones | Consultas batch Hive sobre almacenamiento distribuido | DAG de transformaciones perezosas y acciones batch |
| Consultas existentes | Q01–Q10 y modelo en postgres/; ejecución actual bloqueada por rol | Q01–Q10 históricas; dos pipelines equivalentes nuevos en benchmarks/ | Cinco consultas y despliegue pendientes de Dylan | S01/S03/S04/S06/S07/S09, ventanas/joins; SQL diario del benchmark |
| Organización física | PK/FK, índices B-tree del proyecto; optimizador relacional | Índices compuestos existentes; collation simple en benchmark | Bloques, replicación HDFS; particiones/formato de tablas Hive | Particiones, shuffle, caché y AQE configurable; Parquet/JSONL |
| Distribución/escalado | Servidor; réplicas/particionado requieren diseño adicional | Replica set/sharding requieren despliegue adicional | Diseñado para varios nodos; este repo no demuestra dos nodos | Ejecutores/tareas en clúster; aquí solo local[2] |
| Costes | Mantenimiento de índices/restricciones, joins e I/O | Índices/escrituras, memoria y posibles spills de agregación | Transferencia de bloques, arranque y jobs batch | JVM, lectura/validación, materialización, shuffle y escritura |
| Adecuación urbana | Integridad de sensores, zonas y organismos; catálogos coherentes | Evolución documental, eventos y consultas por sensor/fecha | Históricos voluminosos y conservación de archivos | Series, correlación, tendencias/anomalías y agregados de gran volumen |
| Ventajas | Integridad explícita, SQL expresivo, transacciones | Estructura flexible y agregación sobre documentos | Almacenamiento distribuido más procesamiento propio con Hive | API y SQL comunes, ventanas/joins y ejecución paralela |
| Límites | Esquema y operaciones deben planearse; no implica distribución automática | Referencias entre motores no son FK; índices no aceleran todo agregado | HDFS no es por sí solo un motor SQL; dos nodos aún sin evidencia | No reemplaza el catálogo transaccional; local[2] no acredita clúster |
| Experimentos de esta tarea | PENDIENTE: servicio responde, acceso de javier rechazado | J3 ejecuta agregados sobre la misma población y conserva plan | PENDIENTE: sin herramientas/despliegue/mediciones disponibles | J3 mide shuffle=8 frente a 2; evidencia y cifras en resultados |

## Qué permite concluir la comparación

Experimento del 30/11/2026, snapshot `mongo-demo1m-20261130`: 1.000.008 filas,
tres repeticiones por variante, resultados equivalentes (129 sensores y
39.644 grupos diarios). Medianas en segundos del **pipeline completo**, con
fases y costes diferentes entre motores:

| Operación | Spark shuffle=8 | Spark shuffle=2 | Mongo índices existentes | PostgreSQL | Hive |
|---|---:|---:|---:|---|---|
| Conteos por sensor | 9.330633 | 9.690346 | 0.293844 | PENDIENTE | PENDIENTE |
| Agregados diarios | 9.960877 | 10.012074 | 5.342760 | PENDIENTE | PENDIENTE |

Reducir shuffle no mejoró la mediana total en estos ensayos. Los tiempos
Mongo incluyen cálculo/red/normalización/huella/escritura; Spark incluye
lectura/validación/cachés/cálculo/escritura y excluye huellas posteriores.
No convertir esta tabla en un speedup puro de motor. Rango, media, dispersión,
plan y cada repetición están conservados en la evidencia J3 enlazada arriba.

La selección depende de estructura, volumen y operación: un catálogo con FK,
un evento documental, un histórico replicado y una correlación por períodos
tienen necesidades diferentes. Los cuatro componentes pueden compartir
identificadores y conservar funciones distintas en el flujo del equipo.

Los experimentos comparan conteos por sensor y agregados diarios **equivalentes**,
con población y resultados comprobados. Sus totales describen rutas diferentes
(archivo Spark/colección Mongo): no constituyen un ranking universal de motores.
Solo la variante Spark cambia una variable controlada; su conclusión debe
limitarse a los recursos, snapshot y repeticiones observados. No se atribuyen
ventajas medidas a PostgreSQL o Hive sin sus aportes. No se comparan `hdfs dfs
-put/-get` con SELECT/aggregates.

## Integración de mediciones pendientes

Fabio y Dylan deben entregar tres repeticiones por variante con el contrato
Python `benchmarks.contrato_resultados.validar_registro`: motor, consulta,
filtros UTC, snapshot y huellas comunes, configuración, plan, recursos, fases
realmente separables y estado. Ejecutar `python -m benchmarks.comparar` sobre
sus archivos y los de Javier. Una población diferente queda NO_COMPARABLE,
aunque tenga igual conteo o el mismo nombre de snapshot. Los campos ausentes
son pendientes; no se rellenan con números hipotéticos.

Referencias primarias para ampliar la matriz: [PostgreSQL](https://www.postgresql.org/docs/current/),
[MongoDB Aggregation](https://www.mongodb.com/docs/manual/aggregation/),
[HDFS](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html),
[Hive](https://hive.apache.org/),
[Spark 4.0.1](https://spark.apache.org/docs/4.0.1/sql-performance-tuning.html).
