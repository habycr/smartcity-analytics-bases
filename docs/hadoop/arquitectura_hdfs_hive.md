# Arquitectura HDFS / Hive

## Servicios y decisiones

| Servicio | Función | Persistencia propia | Acceso |
|---|---|---|---|
| namenode | Espacio de nombres, metadatos, ubicación de bloques | volumen namenode: `/data/nn` | RPC 8020, HTTP 9870 |
| datanode1 | Almacenar y servir bloques reales | volumen datanode1: `/data/dn` | red privada Docker |
| datanode2 | Segunda copia y disponibilidad ante caída de DN1 | volumen datanode2: `/data/dn` | red privada Docker |
| metastore | Catálogo de tablas, tipos y ubicaciones HDFS | volumen metastore: `/data/metastore/derby` | Thrift 9083 interno |
| hiveserver2 | JDBC, compilación y ejecución de HiveQL | volumen hiveserver2: logs y temporales | JDBC 10000, HTTP 10002 |

Los puertos publicados solo escuchan en `127.0.0.1`. Servicios y volúmenes tienen
etiqueta `org.smartcity.component=hadoop-sprint2`, red bridge propia y proyecto
`smartcity_hadoop_s2`. Sin modo privilegiado, sin montar el socket Docker en
contenedores y sin reutilizar los volúmenes de PostgreSQL/MongoDB.

```mermaid
flowchart LR
  E[Edward: intercambio validado] --> R[RAW JSONL + manifiesto]
  R --> C[CURATED Parquet]
  C --> NN[NameNode: ubicaciones]
  NN --> DN1[DataNode 1 / volumen 1]
  NN --> DN2[DataNode 2 / volumen 2]
  DN1 <-->|réplicas reales| DN2
  C --> HS[HiveServer2 / MR local]
  HM[Metastore Derby persistente] <--> HS
  HS --> J[JDBC / DBeaver]
  C --> S[Spark de Javier / cliente HDFS]
  HS --> A[ANALYTICS / exportaciones para Fabio]
```

La imagen base oficial queda fijada por el digest linux/amd64
`sha256:848e58e8bd760a6f58f218621758ee59ce5de234286c90a10bc9a736c8c8aacc`.
Incluye Hadoop 3.3.6, Hive 4.0.1, Tez 0.10.4 y OpenJDK 8u342. El Dockerfile solo
crea directorios, asigna dueño `hive` y copia la configuración del proyecto.
No instala paquetes globales ni utiliza un tag flotante sin digest.
Las versiones Hive/Hadoop corresponden a la distribución oficial
[Hive 4.0.1](https://hive.apache.org/general/downloads/).

**Motor elegido:** `hive.execution.engine=mr`,
`mapreduce.framework.name=local`. Hive ejecuta tareas MapReduce reales dentro de
HiveServer2 y lee HDFS. Esto mantiene el consumo de memoria acotado para este
equipo; no hay ResourceManager, NodeManagers ni procesamiento distribuido de
Hive. Añadir YARN/Tez sería un bloque separado si la evaluación lo exige.

## Bloques, réplica y persistencia

Bloque de 16 MiB, replicación 2. Dos DataNodes usan UUID y volúmenes distintos.
La prueba no se limita a leer `dfs.replication`: examina cada bloque en `fsck
-files -blocks -locations`, exige dos ubicaciones distintas y registra sus UUID.
Un archivo menor de 16 MiB ocupa un bloque con dos réplicas; el RAW de 223 MB
produce varios bloques reales. Tamaño lógico, bytes replicados y capacidad del
disco son conceptos distintos.

Ambos contenedores están en un host y pueden usar el mismo disco físico. Sus
capacidades reportadas no se suman como si fueran dos discos independientes.
La caída de un DataNode no simula perder la computadora, el disco ni el NameNode.
No hay HA: perder el único NameNode impide acceder al espacio de nombres.

Safe Mode exige dos nodos vivos al arrancar. El chequeo inicial del NameNode
permite que el RPC responda incluso en Safe Mode, evitando un bloqueo circular
antes de iniciar DataNodes. El controlador espera después la salida normal de
Safe Mode. No la fuerza. La detección de caída usa heartbeats de 1 s y revisión
de 5 s, apropiadas para la demostración local, no una recomendación productiva.

La primera inicialización formatea únicamente un directorio NN vacío. Un NN
con VERSION se reutiliza; un directorio no vacío sin VERSION causa error. Derby
solo se inicializa cuando no existe y después se verifica su esquema. `stop` y
`up` preservan los cinco volúmenes. Para respaldo, detener este proyecto y copiar
sus volúmenes de forma consistente, incluidos NN y catálogo; respaldar solo los
DataNodes no permite reconstruir automáticamente los nombres de archivos.

## Organización

```text
/smartcity/
  raw/{sensores,mediciones,eventos,fuentes}/
  curated/{sensores,mediciones,eventos}/
  analytics/{hadoop,hive,spark}/
  metadata/<snapshot_id>/manifiesto.json
  pruebas/hdfs_operaciones/<uuid>/
```

Las lecturas y eventos de cada snapshot se publican en subdirectorios separados.
Los directorios de sensores/fuentes se reservan para integración futura; no se
inventan catálogos ni se afirma haberlos cargado. Cada snapshot tiene un único
manifiesto de finalización; Hive no crea tablas sobre cargas incompletas. Una
reserva fallida queda para inspección, nunca se limpia automáticamente.

RAW conserva el intercambio recibido. CURATED valida campos/tipos, sin borrar
duplicados ni corregir datos silenciosamente. ANALYTICS reserva resultados por
motor. En esta versión los resultados consultados se conservan en TSV y JSON
fuera de Git; no se afirma que la carpeta ANALYTICS contenga esas exportaciones
si aún no se publicaron allí.

## Alcance de la evaluación

El enunciado original permite despliegues locales/pseudodistribuidos y pide un
dataset de al menos 100 MB; la petición actual añade dos DataNodes independientes,
red Docker, réplica comprobada y recuperación. Se adopta ese alcance más estricto.
La división de trabajo asigna infraestructura/Hive a Dylan, ETL a Edward, Spark
a Javier y visualización a Fabio. No convierte propuestas de integración en
acuerdos aprobados. No se encontró una rúbrica revisada como archivo adicional;
los criterios adicionales se toman de la petición transcrita y así se identifican.

Documentación primaria de operación:
[HDFS User Guide 3.3.6](https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-hdfs/HdfsUserGuide.html),
[HDFS Commands](https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-hdfs/HDFSCommands.html).
