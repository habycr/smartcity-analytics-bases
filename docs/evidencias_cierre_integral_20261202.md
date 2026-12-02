# Índice de evidencias — cierre integral 02/12/2026

Base `500610e`, rama `feature/sprint2-cierre-integral-edward`.
Los artefactos completos quedan fuera de Git en
`/home/javier/Documentos/SmartCity_Cierre_Integral_20261202/evidencias`.
`SHA256SUMS` cubre sus archivos regulares; `estado-git-final.json` registra commits
y estado final, y `archivos-cierre.tsv` relaciona rutas/estados/hash del código.
El respaldo SQL y los datasets están bajo el directorio hermano `datos/`.

| Artefacto relativo a evidencias | Resultado | Alcance |
|---|---|---|
| `resumen-validacion-final.json` | FUNCIONAL_CON_PENDIENTES | 34 verificaciones de evidencia; siete suites, 245 tests |
| `recepcion-verificada.json` | PASS | Archivos, hashes, estructuras y extracción segura |
| `noaa-simulacion-reproduccion.json` | PASS | Cuatro RAW idénticos byte a byte |
| `mongo-tipos-volumen.json` | PASS | 2 millones, BSON y almacenamiento |
| `mongo-dashboard-final.json` | 17 PASS | Adaptador conectado |
| `mongo-q01-q10-control-independiente.json` | 10 PASS | Resultados Q01–Q10 |
| `epa-zip-mongo-curated.json` | PASS | Población original EPA en tres representaciones |
| `hdfs-raw-topologia-operaciones.json` | 9 PASS | DataNodes, réplicas, recuperación y seis comandos |
| `hdfs-snapshots-finales.json` | 14 PASS | Curated, analytics y exportación PG con réplicas por bloque |
| `hdfs-persistencia-snapshots-previos.json` | PASS | 16 archivos previos preservados, 129 finales, FSCK HEALTHY |
| `etl-hdfs-ubuntu.log` | COMPLETADO | Ejecución PySpark directa desde HDFS, destino nuevo |
| `etl-arrow-windows-ubuntu.json` | PASS | Contenido, tipos, referencias y multiplicidad |
| `etl-except-all-windows-ubuntu.json` | PASS | EXCEPT ALL ambas direcciones en cuatro tablas |
| `calidad-cuarentena-desglose.json` | INFORMATIVO | 14 rechazos y 19 duplicados NOAA explicitados |
| `control_hive_final.json` | 5 PASS | H01–H05 completos contra Arrow |
| `hive-dashboard-matriz.json` | 40 PASS | Filtros, límites, vacíos, paginación y conexión caída |
| `hive-servicios-http-metastore.json` | 4 PASS | HTTP, HiveServer2 y Metastore |
| `dbeaver-jdbc-mismo-driver.json` | PASS | Driver/JRE DBeaver reales, sin interacción GUI manual |
| `spark-publicaciones-ubuntu.log` | COMPLETADO | S01–S10 y perfil movilidad de nuevo en Ubuntu |
| `spark-lectura-curated-hdfs.json` | PASS | PySpark real, ocho archivos hdfs://, 2071956 filas |
| `spark-publicaciones-hdfs.json` | PASS | 61 archivos, subida/recuperación SHA idéntica |
| `postgres-compartido-bloqueo.json` | BLOCKED | Sin perfil ni rol autorizado; no cambios compartidos |
| `postgres-carga-epa-real.json` | PASS | 2 millones EPA, cero huérfanos, catálogo y secuencias |
| `postgres-epa-control-independiente-v2.json` | 32 PASS | Q01–Q10 completos/zona/vacíos/UTC |
| `postgres-dashboard-epa-real.json` | 19 PASS | Adaptador real y complementos |
| `postgres-pruebas_sprint2_adicionales-epa.log` | 46 PASS | Restricciones, trigger y bordes SQL con ROLLBACK |
| `postgres-publicaciones-spark-reales.json` | 10 PASS | Siete publicaciones, contenido, permisos y rollback |
| `postgres-inventario-indice-real.json` | PASS | Vistas, MVs, índices, restricciones y EXPLAIN |
| `postgres-particiones-epa-100000.log` | PASS | 100 mil reales, contenido y poda mensual |
| `postgres-hdfs-recuperacion-epa.json` | PASS | CSV de 2 millones, SHA y referencias |
| `postgres-respaldo-privado.json` | PASS ESTRUCTURAL | Dump durable y TOC; no ensayo adicional de restauración |
| `dashboard-ui-conectado-v2.json` | 44 PASS / exit 0 | 35 consultas, cuatro dominios y tres recálculos PySpark |
| `visual-conectado-v4/resultados.json` | 13 PASS / exit 0 | Chromium conectado, mapa, filtros, anchos, H01, S02 y JS |
| `visual-demo-dark.log` | exit 0 | Recorrido original de Fabio intacto, fixtures y cálculo real |
| `diseno-css-original.json` | PASS | SHA CSS idéntico a base |
| `auditoria-protegidos-historicos.json` | PASS | 35 protegidos; solo diez autorizados cambiaron |
| `benchmark-cuatro-motores.json` | 5 PASS / exit 0 | Cuatro motores + persistido, 3 repeticiones, planes y 69 etapas |
| `benchmark-recursos-resumen.json` | 42 MUESTRAS | CPU/RSS por proceso, alcance explícito |

## Suites automatizadas, sin sumar repeticiones históricas

| Log | Tests | Resultado |
|---|---:|---|
| spark-integrado.log | 142 | OK |
| edward-fixture-final.log | 5 | OK |
| spark-eventos-cierre.log | 5 | OK |
| hadoop-final.log | 46 | OK |
| dashboard-final-sin-etl.log | 25 | OK |
| postgres-suite-real-completa.log | 10 | OK, sin SKIP |
| cierre-suite-completa.log | 12 | OK |

Total: **245 tests en siete suites**, además de las validaciones reales de datos,
SQL, archivos, servicios e interfaz indicadas arriba. Los fixtures sintéticos y
las pruebas con mocks no sustituyen los controles de millones EPA/NOAA reales.

## Intentos previos conservados

No representan aprobación final: uploads RAW v1/v2 con OOM (logs y diagnósticos);
initdb con timeout en postgres-suite-real/reintento; dashboard-final durante ETL;
postgres-epa-control-independiente.json con dos errores del oráculo anual;
dashboard-ui-conectado.log con fallo de serialización al terminar;
visual-conectado interrumpido, visual-conectado-v2 con dos fallos de sincronización,
y visual-conectado-v3 con uno de medición inmediata del viewport. Las correcciones
y repeticiones se explican en el informe A–N. No se borraron ni reescribieron esos
resultados para convertirlos en PASS.

[Informe A–N](informe_cierre_integral_20261202.md),
[reproducción Ubuntu](../cierre/README.md),
[rúbrica oficial](cobertura_rubrica_cierre_integral.md).
