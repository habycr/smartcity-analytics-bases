# Informe de cierre integral — Ubuntu, 02/12/2026

## A. Estado de Git y alcance

Rama `feature/sprint2-cierre-integral-edward`, worktree
`/home/javier/Documentos/GitHub/smartcity-cierre-integral`, creada desde
`origin/development`, base `500610ea5a77fbf9216e2beec5f61b3f28cc3909`.
Edward: `origin/feature/sprint2-etl`, `e920e01e6842cebdf825c782d9fb85160c72966c`,
dos commits adicionales, sin commits faltantes en la comparación inicial.
La integración se hizo por archivos revisados; no mediante merge. El worktree
principal permanece en development y se conservan los otros worktrees.
No hubo push, PR, merge, reset, clean, cambios Azure ni instalaciones globales.

[Archivos creados/modificados](archivos_cierre_20261202.md) e
[índice de evidencias](evidencias_cierre_integral_20261202.md).

Los commits locales finales y el inventario completo de archivos se entregan
junto a este informe en `estado-git-final.json` y `archivos-cierre.tsv` dentro
de las evidencias durables. La descripción de cada commit distingue integración,
controles y documentación. No se intenta registrar el hash de un commit dentro
de sí mismo. Revisar los cambios antes de publicar.

Fabio autorizó expresamente el diff aislado: “Sí: Fabio autoriza los cambios
 descritos”. Se modificaron diez archivos protegidos: `app/adapters/spark.py`,
`app/adapters/spark_live.py`, `app/catalog.py`, `app/services/overview.py`,
`app/streamlit_app.py`, `app/views/visuals.py`, `spark/cli.py`, `spark/exportar.py`,
`spark/publicacion.py`, `spark/reporte_consolidado.py`. No se declara que estén
intactos. Sus pruebas históricas y `spark/pruebas/test_s05_s10.py` se conservaron.
El CSS original es idéntico (SHA-256
`25bdf60f2bd77837ddc5d0aa93703d6cc31d869aeafda57b9d8b64cc300a452b`).
La revisión funcional del equipo sigue siendo conveniente antes de publicar.

## B. Recepción de Edward y procedencia

| Archivo | Bytes | SHA-256 |
|---|---:|---|
| smartcity_datos_final_v1.tar.gz | 384182001 | 51d7bbc9cb1104f2ab1e12a2a08092869846cb6f539527ff8751fdf799c1b082 |
| smartcity_mongo_final.archive.gz | 71000445 | 6c3dca48cb55f0c60d14c3f25b39cf835c59297d5e0c8875b7003387cf60dc51 |
| smartcity_fuentes_originales.tar.gz | 87122542 | 4dadccd8394ac09c16b4b36161e15bd863a4da5ff8607923c00d439e5a96660f |
| SmartCity_Kit_Javier_Cierre_Integral.zip | 89000 | 584cc0ba8a7837766cc484cd0cc1ec313e7ba96adba55f27442fc36903d176ee |

Integridad PASS: extracción a destinos nuevos, rutas/enlaces/archivos especiales
validados, espacio comprobado. Dataset: 3.127.577.023 bytes, 332 miembros; fuentes:
114.710.121 bytes, cuatro archivos; kit: 108.727 bytes, cinco archivos. Se leyeron
la guía completa y el informe de Edward; los auxiliares se revisaron antes de uso.
`raw_mongo`, `raw_extra`, `etl_local` y `runs_final_v1` Windows permanecen intactos.
La guía no autoriza aplicar parches antiguos ni publicar remotamente.

Fuentes: EPA AQS 2025, primeros 1.000.000 registros válidos de cada ZIP PM2.5 y
PM10; NOAA ISD estación 72503014732, LaGuardia NY, 2024/2025. La humedad NOAA es
calculada mediante Magnus, no medición directa. Las fuentes se mantienen separadas
por lugar, unidad, variable, procedencia y naturaleza. Los cuatro RAW NOAA/SIM
se reprodujeron byte a byte con semilla 506 y 30 días, sin descargas nuevas.
Faltan `aqs_sites.zip` y `aqs_monitors.zip`; se reutilizó el catálogo CSV versionado,
por lo que no se acredita reconstrucción del catálogo EPA desde cero.
Todos los eventos, alertas e incidentes son sintéticos ilustrativos.

## C. MongoDB

Instancia privada MongoDB **8.0.38**, loopback `27018`, base nueva
`smartcity_final_v1`, sin `--drop`. Se restauraron **2.000.023 documentos**:
2.000.000 lecturas, 10 eventos, 10 alertas y 3 incidentes; cero fallos.
Se conciliaron 248 grupos de sensores; tipos string/Decimal128/BSON Date/bool
verificados en toda la colección de lecturas. Índices originales aplicados solo
a esta base privada. La recarga de 1.000 filas EPA originales insertó cero y
conservó el total, comprobando idempotencia.

Q01–Q10: diez controles independientes de contenido, orden y límites, además de
17 casos del adaptador conectado. La auditoría ZIP EPA ↔ Mongo ↔ curated verifica
la misma población de dos millones, sin sumar copias de otros motores. Las huellas
multiconjunto son controles probabilísticos; no se presentan como prueba matemática
exhaustiva. La comparación Windows/Ubuntu usa además EXCEPT ALL completo.

El servicio previo Mongo 8.0.34 no era compatible con la identificación del kernel
Ubuntu de esta máquina. Se empleó el binario oficial 8.0.38 con caché WiredTiger
0,5 GiB, datos propios y hash verificado; no se desactivó la guarda del kernel ni
se modificó el servicio anterior. BSON lógico: 770.063.130 bytes; almacenamiento:
163.913.728; índices: 388.481.024. No se acreditan sharding ni replica set.

## D. Hadoop/HDFS

Se reutilizaron cinco contenedores y volúmenes: NameNode, dos DataNodes,
Metastore y HiveServer2. Hadoop 3.3.6, Hive 4.0.1, Java 8 de la imagen, bloques
16 MiB. Ambos DataNodes están registrados, Safe Mode OFF, UUID distintos
`367e6913-b1ba-4eca-9b3d-5c7b9aea6632` y
`de5c71ff-58b4-4f5f-aa64-0f321f06ce10`. Se verificaron réplicas vivas **dos por
cada bloque**, ubicadas en ambos DataNodes, no solo la configuración factor 2.
FSCK global HEALTHY; ningún bloque ausente/corrupto/subreplicado.

`mkdir`, `put`, `ls`, `cat`, `get`, `rm`: ejecutadas realmente en rutas UUID propias,
con comparación de contenido y SHA-256. Los 16 archivos iniciales se conservan;
el inventario posterior contiene 129 archivos. Las pruebas históricas siguen vigentes.

RAW válido: `/smartcity/raw/fuentes/edward_mongo_final_ubuntu_v3` y
`/smartcity/raw/fuentes/edward_extra_final_ubuntu_v1`. Los cuatro JSONL de cada
publicación se recuperaron completos y sus hashes coinciden antes de ejecutar ETL.
Curated: `/smartcity/curated/{mediciones,eventos,alertas,incidentes}/edward_s2_final_ubuntu_v1`,
32 partes Parquet y manifiesto final. Analytics:
`/smartcity/analytics/spark/edward_s2_final_ubuntu_v1`, 61 archivos, 578.279.375 bytes,
todos recuperados con SHA idéntico, incluidas las publicaciones S07 de un millón.
La exportación PG usa otro snapshot y no se concatena a las observaciones EPA.

Fallos conservados: primer intento RAW agotó NameNode 512 MiB; segundo agotó ambos
DataNodes 384 MiB. Se actualizaron en caliente los límites a 1 GiB cada uno,
sin reconstruir ni borrar volúmenes, y el tercer intento completó. NN/DN1/DN2
mantienen un reinicio cada uno; HMS y HS2 cero. Sin reinicios adicionales al cierre.
Las rutas v1/v2 fallidas no tienen manifiesto aprobado y se preservaron.
Dos contenedores sobre un solo computador/disco no constituyen dos hosts físicos
ni alta disponibilidad. Hive ejecuta MapReduce local; no se afirma YARN.

## E. ETL real y contratos

PySpark **4.0.1**, Python **3.12.3**, JRE privado **17.0.21.1**, `local[2]`, heap
1.536 MiB. ETL completo leyó directamente `hdfs://127.0.0.1:8020/...` y escribió un
destino Ubuntu nuevo; no se reutilizó el resultado Windows como ejecución actual.
Duración reportada: **1.638,165 s**; pared del comando: 27:49,83 con preparación.
El RSS del padre Python medido por time no representa el máximo del JVM.

| Colección | Entrada | Aceptadas | Rechazadas | Duplicadas |
|---|---:|---:|---:|---:|
| Lecturas | 2071989 | 2071956 | 14 | 19 |
| Eventos | 62 | 62 | 0 | 0 |
| Alertas | 42 | 42 | 0 | 0 |
| Incidentes | 23 | 23 | 0 | 0 |

Aceptadas: EPA real 2.000.000; NOAA real 43.156; SIM 28.800. Los 14 rechazos son
siete IDs NOAA con dos versiones conflictivas cada uno; los 19 duplicados exactos
son NOAA. Se mantienen cuarentena, duplicados y calidad; no se corrigen en silencio.
Cero referencias externas de eventos/alertas y cero condiciones originales mezcladas.
Tipos, decimales, fechas, contenido y multiplicidad coinciden con Windows mediante
Arrow y EXCEPT ALL en ambas direcciones sobre todas las columnas de cuatro tablas.
Una comprobación adicional Spark leyó curated desde HDFS: ocho inputFiles HDFS,
2.071.956 filas y mismos conteos por fuente. El array vacío inputFiles de una
proyección cacheada del informe ETL no se usa como prueba de lectura; se conserva.

[Contrato Sprint 2](contrato_sprint2.md): **propuesta de integración**, no acuerdo
ratificado por todo el equipo. Conserva sensor_id, zona_id, fecha_utc, variable,
unidad, fuente y sintetico. `registro_id` RAW → `lectura_id` curated con colección
y tipo Mongo; un solo origen Mongo por snapshot. Valor decimal textual RAW →
DECIMAL(18,6); UTC y filtros [desde,hasta), sin inventar realidad ni coordenadas.
Valores requeridos inválidos/nulos y conflictos van a cuarentena; referencias
fuera del snapshot impiden publicar. S02/S08 requieren curated válido y rechazan
IDs de evento duplicados antes de filtrar. El ID SQL BLAKE2b negativo de ocho bytes
es un mapeo diferente, exportado como id_observacion textual; no sustituye al ID Mongo.

S01 recibe DataFrame y entrega sensor_id/cantidad_lecturas, orden descendente por
cantidad y ascendente por sensor_id, con filtros opcionales documentados. La
función analítica, lectura y CLI siguen separadas. Los tests pequeños no acreditan
por sí mismos la prueba de millones.

## F. Hive

Base externa nueva `smartcity_edward_s2_final_ubuntu_v1`, sobre Parquet HDFS.
Expectativas independientes Arrow sobre toda la población, no solo ausencia de
excepciones:

| Consulta | Esperado | Obtenido | Estado |
|---|---|---|---|
| H01 | 270 sensores, suma 2071956 | 270; suma igual | PASS |
| H02 | NOAA-temperatura, 21582 | NOAA-72503014732-temperatura; 21582 | PASS |
| H03 | NOAA real/SIM separados, 2 grupos | 21582/2880; medias 14,0967611899/23,4988017361 °C | PASS |
| H04 | 11 grupos; 62 eventos | 11; suma 62 | PASS |
| H05 | 87229 grupos; suma lecturas | 87229; 2071956 | PASS |

H01.tsv–H05.tsv completos, incluido H05 de 5,4 MB. Matriz de dashboard Hive:
40 PASS de filtros, vacíos, límites temporales, paginación, entradas inválidas y
conexión caída, con control independiente. HTTP NameNode y HS2, Metastore TCP
interno y SHOW DATABASES respondieron. JDBC real con **el mismo JRE 25 y driver
Hive 4.0.1 standalone de DBeaver** recuperó 2.071.956. El uso manual de la GUI de
DBeaver está preparado, no acreditado como interacción humana ejecutada.

Navegador: http://127.0.0.1:9870 y http://127.0.0.1:10002.
DBeaver: `jdbc:hive2://127.0.0.1:10000/smartcity_edward_s2_final_ubuntu_v1;auth=noSasl`,
clase `org.apache.hive.jdbc.HiveDriver`, sin usuario/contraseña para NOSASL local.
El Metastore no se expone públicamente. No se cambiaron Java ni conexiones Azure.

## G. Spark S01–S10

Publicaciones nuevas `runs_ubuntu_v1`, snapshot común `edward_s2_final_ubuntu_v1`,
IDs aprobados por el ejecutor y manifiestos COMPLETADO. No se editaron manifiestos
Windows. S10 conserva PENDIENTE si S02/S08 no existen en snapshots históricos;
con estas publicaciones consolida las nueve consultas completas.

| Consulta | Resultado real | Publicación | Dashboard | Estado |
|---|---|---|---|---|
| S01 | 270 sensores; suma 2071956 | s01-final | ejecutada | PASS |
| S02 | 11 grupos; 62 eventos | s02-final | publicada y recálculo real | PASS |
| S03 | 1450 grupos mensuales PM2.5; 1000000 lecturas | s03-final | ejecutada | PASS |
| S04 | 1440 pares SIM; r=0,9512700082782655 | s04-final | ejecutada | PASS |
| S05 | 182 grupos reales; suma 2043156; perfil movilidad 2880 SIM | s05-final + s05-perfil-movilidad | publicada y recálculo real total 2071956 | PASS |
| S06 | 605 días; 603 medias móviles válidas | s06-final | ejecutada | PASS |
| S07 | 1000000 resultados PM2.5 | s07-final | página acotada ejecutada | PASS |
| S08 | 3 grupos; 62 eventos | s08-final | publicada y recálculo real | PASS |
| S09 | 12 filas mensuales; 8 comparables | s09-final | 2024/2025 seleccionados | PASS |
| S10 | 9 consultas COMPLETADO | s10-final | ejecutada | PASS |

S04 solo simulación coherente por zona/hora, sin inferir causalidad. S06 no es
predicción. S07 no prueba incidentes regulatorios. S08 es GROUP BY, no K-means.
S09 NOAA enero: 744 celdas comunes, 2,81068548→0,27941084 °C; diferencia
−2,53127464 °C. Un porcentaje en Celsius no es una razón física de temperatura;
febrero bisiesto y cobertura parcial impiden afirmar comparación de años completos.

## H. PostgreSQL con EPA real

**Privado 16.15**, socket Unix propio `/tmp/smartcity-cierre-20261202/postgres-privado`,
puerto 55442, sin TCP, directorio 700. 2.000.000 observaciones EPA, sin datos DEMO,
1.528 sensores de catálogo, 1.094 ubicaciones, 176 organismos. COPY por lotes 8192,
146,978 s; secuencias identity sincronizadas tras IDs explícitos. Cero huérfanos.
Catálogo completo ≠ 248 sensores EPA con lecturas en esta muestra.

Q01–Q10: 32 comprobaciones independientes (población completa, zona, zona vacía y
límite UTC) y 19 casos del adaptador real, incluidos cinco complementos C01–C05.
Q10 predeterminado usa 2025: excluye **1.728 observaciones UTC en 2026** presentes
en los archivos anuales EPA. El primer oráculo esperaba equivocadamente toda la
población y falló dos casos; se corrigió el control por la ventana documentada,
no el SQL ni los datos, y la ejecución v2 aprobó 32/32. Límites reales del dataset:
2025-01-01T06:00Z a 2026-01-01T08:00Z.

Seis vistas y dos materializadas pobladas, 18 índices incluidos los del publicador,
funciones/procedimientos, auditoría/trigger y restricciones comprobados. Integridad
histórica: 32 checks antes de cargar y ROLLBACK. Scripts Sprint 2 y 46 bordes
adicionales ejecutados sobre EPA con ROLLBACK. EXPLAIN ANALYZE utilizó
idx_medicion_sensor_fecha. Prueba aislada de particiones: 100.000 EPA reales,
50.000 enero + 50.000 febrero, igualdad de contenido y poda a enero demostradas.
`public.medicion` no fue reemplazada por una tabla particionada.

Publicador: siete agregados permitidos S01/S03/S04/S05/S06/S09/S10, comparación
exacta con Parquet, idempotencia, rechazo de cambio de contenido y rollback real
SQL42501 con rol privado sin permiso de detalle. Lector solo SELECT; publicador
no tiene escritura sobre mediciones. S02/S08/S07 permanecen en archivos/HDFS:
no se amplió silenciosamente el CHECK ni el límite histórico del esquema de Fabio.

`vw_exportacion_hdfs`: 2.000.000 filas, CSV 322.669.749 bytes; recuperado de HDFS
con SHA-256 `704602043e6b8b0c1b08361783c19094dae1f76ee0c8dd4f644647febeda8c45`.
También 1.528 sensores, referencias válidas, Decimal/UTC/IDs negativos conservados.
Snapshot `pg_epa_cierre_ubuntu_v1`, rutas raw/sensores y raw/mediciones propias.
La misma EPA no se sumó a Mongo como población adicional.

Se guardó además un respaldo custom privado en `datos/respaldos/postgres_epa_cierre_20261202.dump`,
sin propietarios/ACL. Se verificaron SHA y tabla de contenidos con pg_restore --list;
no se ejecutó otra restauración y no se acredita como ensayo de recuperación SQL.

**Instancia compartida: BLOCKED**. Se buscaron perfiles/variables/archivos locales
sin mostrar secretos ni cambiar permisos; ninguno utilizable. Puerto 5432 activo,
rol javier inexistente. No se crearon roles ni se alteraron bases compartidas.
La evidencia privada no acredita acceso ni despliegue en la instancia del equipo.

## I. Dashboard conectado y diseño

35 consultas obligatorias ejecutadas mediante widgets: PG10, Mongo10, Hive5,
Spark10; cinco complementarias PG verificadas además por su adaptador. No solo
opciones visibles. AppTest completo: **44/44 PASS, código 0**, incluidos cuatro
dominios, cuatro tarjetas, filtros, invalidación y tres procesos PySpark reales.
La primera ejecución aprobó las 44 aserciones pero salió 1 al serializar Decimal
en su comprobador; se conservó esa evidencia, se corrigió el comprobador y se
repitió completo con salida nueva. No se atribuye PASS al comando fallido inicial.

Proveedor curated: lectura Arrow por lotes de 8192 para agregados de presentación,
no listas de dos millones ni pandas como sustituto de Spark. Energía conserva
subconjunto acotado, unidades y cobertura; potencia no se suma como energía.
Naturaleza y fuente se etiquetan separadas. KPIs sin cobertura muestran N/D;
movilidad no usa PM2.5 como sustituto. Coordenadas SIM nulas no se inventan.
Estados de sensor se toman del catálogo PG, no se deducen de lecturas.

El recorrido visual original de Fabio se ejecutó intacto en modo Demo con sus
fixtures, filtros, mapa, capas, anchos 1280/1440/1920 y recálculo real; no acredita
por sí solo cobertura EPA. Se fijó tema oscuro por entorno para la paleta original,
sin cambiar CSS/disposición. Las capturas claras iniciales se conservaron.
Recorrido Chromium conectado final: **13/13 PASS, código 0**, cuatro dominios,
filtro SIM, mapa real/capa, H01 en HiveServer2 y S02 publicada con run/snapshot
visibles, sin errores JavaScript. Capturas en `visual-conectado-v4/`. El primer
recorrido falló por esperas/selección y se interrumpió; no acredita tarjetas ni
anchos. La v2 registró dos fallos de sincronización con formularios; la v3, un
fallo de medición inmediata al redimensionar. La v4 exige cuatro tarjetas, espera
formularios y ajuste de Plotly y mantiene el mismo límite de dos píxeles. Todos
los intentos se conservaron; no hubo cambios CSS para lograr PASS.

Dashboard real: http://127.0.0.1:8501. Los procesos/entornos privados alojados en
/tmp son de esta sesión; deben reconstruirse tras su eliminación o reinicio.
Curated, publicaciones y evidencias se guardan fuera de /tmp como se indica abajo.

## J. Benchmark equivalente

Población idéntica **2.000.000 EPA reales, 248 sensores**, conteo y orden
contrastados con Arrow antes de aceptar cada medición. Una sesión por motor,
un calentamiento y tres repeticiones medidas de cliente hasta recuperar agregados.

| Motor / variante | Calentamiento (s) | Repeticiones (s) | Mediana (s) |
|---|---:|---|---:|
| PostgreSQL_temporal | 0.534858 | 0.494765, 0.500406, 0.489505 | 0.494765 |
| MongoDB | 4.133538 | 1.107743, 1.057020, 1.040240 | 1.057020 |
| Hive | 4.645698 | 4.455204, 4.453508, 4.461884 | 4.455204 |
| Spark | 4.213226 | 0.627224, 0.521984, 0.376923 | 0.521984 |
| Spark_persistido | 0.430326 | 0.365165, 0.323096, 0.287054 | 0.323096 |

Carga PG TEMP + ANALYZE: **112.942675 s**; preparación Spark persistido: **0.875439 s**, excluidas de las medianas pero reportadas por separado.

Versiones: PG 16.15, Mongo 8.0.38, Hive 4.0.1, Spark 4.0.1, Java 17.0.21.1.
Intel i5-1135G7 @2.40GHz, ocho CPU lógicas, 16.390.160.384 bytes de RAM
utilizable, sin swap, un disco ADATA XPG EX500. Spark local[2], heap 1536 MiB;
contenedores NN/DN 1 GiB cada uno, HMS 640 MiB y HS2 1600 MiB.

PG usa una TEMP sin índices de diez columnas; Mongo BSON con sus índices;
Hive Parquet HDFS y MR local; Spark Parquet local y variante sensor_id persistida.
El Parquet de entrada contiene además NOAA/SIM, filtrados explícitamente; solo se
comparan los mismos dos millones EPA. No se vació la caché OS ni se igualaron
formatos, índices, recursos o planes. Inicio, carga y persistencia no se confunden
con consulta. Los planes/versiones completos están en benchmark-cuatro-motores.json.
Son mediciones cálidas del núcleo COUNT y este equipo, no ranking universal.
No se incluyen la validación completa del contrato S01, CLI ni publicación.
Las variantes Spark se interpretan separadas, sin ocultar el coste de preparación.

Spark: 69 etapas registradas, shuffle leído 191590 bytes y escrito 113910 bytes; spill memoria 0 y disco 0 bytes. CPU executor acumulada 5.343207 s.
Son contadores de toda la aplicación: incluyen calentamientos, repeticiones de ambas variantes y preparación; no equivalen a una consulta ni a tiempo pared.


Recursos del benchmark: 42 muestras cada dos segundos, iniciadas durante COPY PG
y cubriendo la fase Spark. Mayor VmHWM leído: cliente Python 151.088 KiB y JVM
811.292 KiB; no son memoria total única del host ni picos completos de los otros
servidores. Los HWM de Mongo/Streamlit incluyen actividad previa de la sesión.
Detalle: benchmark-recursos.jsonl y benchmark-recursos-resumen.json. El host
mantuvo IDE/navegador y actividad ajena; no fue un entorno de laboratorio aislado.

## K. Pruebas y resultados reales

| Componente y unidad contabilizada | PASS | FAIL final | SKIP final | BLOCKED |
|---|---:|---:|---:|---:|
| PostgreSQL: suite histórica de adaptador | 10 | 0 | 0 | 1 acceso compartido |
| Mongo: 17 adaptador + 10 consultas independientes | 27 | 0 | 0 | 0 |
| Hadoop: unittest | 46 | 0 | 0 | 0 |
| Hive: 5 consultas completas + 40 matriz conectada | 45 | 0 | 0 | 0 |
| ETL: ejecución, Arrow, EXCEPT ALL, auditoría EPA, reproducción NOAA/SIM | 5 | 0 | 0 | 0 |
| Spark: 142 históricos + 5 Edward + 5 eventos | 152 | 0 | 0 | 0 |
| Dashboard: 25 unit/integración + 44 AppTest + 13 Chromium conectado | 82 | 0 | 0 | 0 |
| Integración: suite nueva de cierre | 12 | 0 | 0 | 0 |
| Benchmark: cuatro motores + variante Spark persistida | 5 | 0 | 0 | 0 |

Controles adicionales reales, no incluidos en los totales anteriores: PG 32 de
integridad inicial, 32 oráculo EPA, 19 adaptador EPA, 46 bordes SQL y 10 publicador;
verificación SQL, particiones, carga y exportación/recuperación EPA. HDFS 9 RAW +
14 snapshots, preservación de anteriores y FSCK global. Hive cuatro servicios y
JDBC real. Publicaciones Spark HDFS 61 archivos y lecturas Spark HDFS verificadas.
La conexión compartida y las actividades humanas no se convierten en SKIP/PASS.

Los conteos de esta matriz usan la unidad indicada; no suman checkpoints SQL,
filas o fases de datos como si fueran tests unittest homogéneos. Las ejecuciones
históricas/base y los intentos fallidos se conservan por separado.
Spark 142 tests, Edward 5, eventos nuevos 5; Hadoop 46; dashboard 25; adaptador PG
10 sin SKIP; cierre 12. No se editaron pruebas históricas para lograr PASS.

Incidencias de preparación conservadas: timeouts initdb de 30 s durante carga de
disco; timeout AppTest histórico de 10 s durante ETL; OOM HDFS iniciales;
oráculo PG Q10 corregido por semántica UTC; serialización Decimal del comprobador
UI. Las repeticiones finales se distinguen mediante nombres de evidencia nuevos.
No se declaran aprobados los intentos con salida no cero.

Evidencia durable: `/home/javier/Documentos/SmartCity_Cierre_Integral_20261202/evidencias`.
Datos nuevos: `/home/javier/Documentos/SmartCity_Cierre_Integral_20261202/datos`.
Los JSON/TSV/logs/capturas completos y un índice SHA-256 quedan fuera de Git.
El listado de evidencias versionado enlaza nombres y resultados; los hashes
permiten detectar alteraciones posteriores, no reemplazan las aserciones.

## L. Enunciado, división y rúbrica

[Mapa de 12 criterios / 100 puntos](cobertura_rubrica_cierre_integral.md), con
implementación, evidencia, estado, responsable y límites por requisito. Se usa
el PDF oficial de 28 páginas; la transcripción histórica de siete criterios se
preserva pero no lo sustituye. Portada CE-3191 frente a nombre CE3101: confirmar
con el docente. No se asigna una nota ni se acreditan defensa/AFAC humanas.
La división orienta responsabilidades y no autoriza deshacer trabajo de otros.
Dylan: HDFS/Hive y aportes financieros; Edward: fuentes/ETL/S02/S08; Javier:
Spark/análisis/pruebas/comparación y cierre; Fabio: dashboard/publicaciones.
La migración PostgreSQL y mejoras de Fabio se validaron sin alterar el Sprint 1.

## M. Pendientes finales por responsable

| Responsable | Tipo | Pendiente |
|---|---|---|
| Javier | revisión y reproducción | Revisar commits/cifras, ensayar demo, reconstruir entornos temporales si se eliminan; no publicar sin revisión |
| Dylan | infraestructura y GUI | Validación manual DBeaver, revisar límites de memoria y capacidad; plan de respaldo externo y hosts distintos si se pide tolerancia física |
| Edward | datos y contrato | Entregar fuentes de catálogo EPA ausentes, ratificar política de conflictos/IDs y propuesta con equipo; obtener fuentes reales de movilidad/energía si se exigen |
| Fabio | revisión funcional autorizada | Revisar diff integrado, textos de fuente/naturaleza, cobertura y capturas; acordar eventualmente publicación SQL S02/S08 sin alterar contrato silenciosamente |
| Equipo | permisos | Gestionar perfil/rol autorizado PostgreSQL compartido; mantener BLOCKED hasta conexión y pruebas reales allí |
| Equipo | humano/administrativo | Confirmar código de curso; revisar informe, completar aportes personales AF/AC, ensayo y defensa oral |

No hay datos reales de movilidad, energía o sucesos oficiales en esta entrega;
las demostraciones respectivas son sintéticas y se identifican. No se inventan
credenciales, precios, coordenadas ni testimonios. No hay prueba multihost ni de
caída física del único disco. Ninguno de estos límites se oculta tras fixtures.

## N. Conclusión

**Integración funcional con pendientes menores**, dentro del alcance local
comprobado con EPA/NOAA reales y simulación identificada. Las fases técnicas se
sustentan en contenido, referencias, SHA, lecturas reales HDFS, SQL y recálculos;
la instancia PostgreSQL compartida continúa bloqueada por acceso y las revisiones
humanas/documentales indicadas siguen pendientes. No se declara proyecto 100 %
verificado en la infraestructura compartida ni se ha publicado la rama.

Reproducción Ubuntu: [comandos completos](../cierre/README.md), dependencias separadas,
rutas nuevas y sin cambios globales. Análisis de recursos/costes:
[análisis financiero](analisis_financiero_cierre.md). Preparación humana:
[guía de defensa](defensa_cierre_integral.md).
