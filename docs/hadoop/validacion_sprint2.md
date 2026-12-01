# Validación ejecutada — 1 de diciembre de 2026

Base `origin/development`: `cd02cd13712b6555a9bf6dd42216d23427c1a421`.
Árbol inicialmente limpio, rama inicial development; rama de entrega
`feature/sprint2-hadoop-hdfs-hive`. No se reutilizó una rama preexistente.
`git fetch origin` ejecutado antes de crearla. Sin push, PR, merge ni Azure.

Evidencia externa de esta sesión:
`/home/javier/Documentos/SmartCity_Evidencias_Sprint2_Hadoop/ejecucion_20261201T063110Z`.
En adelante **E** significa esa ruta. `comandos.jsonl` registra backend, comando,
salida real, código esperado/obtenido y duración; los archivos de prueba registran
PASS/FAIL/SKIP por caso. No se incluyen credenciales del entorno en los manifiestos.

## Datos efectivamente utilizados

| Snapshot | Lecturas | Eventos | RAW lecturas | Parquet lecturas | Calidad |
|---|---:|---:|---:|---:|---|
| fixture_hadoop_v1 | 12 sintéticas | 3 sintéticos | 3272 B | 3675 B | 0 rechazos/duplicados/repeticiones |
| epa_integracion_20261201 | 500000 etiquetadas observadas | 10 DEMO | 223197665 B | 26081087 B | 0 rechazos/duplicados/repeticiones |
| pg_demostracion_20261201 | 100 DEMO | 0 | 31708 B | 4889 B | 0 rechazos/duplicados/repeticiones |

EPA se exportó de `smartcity_integracion.lecturas`, sin modificar MongoDB.
250000 `pm25` y 250000 `pm10`, fuente registrada `EPA AQS hourly 2025`.
Su RAW supera 100 MB; es un único origen real disponible, no dos fuentes
independientes. Se verificó la procedencia declarada en la base y manifiestos,
no se volvió a cotejar contra los ZIP originales EPA. Los diez eventos tienen
fuente `DEMO - reglas ilustrativas sobre EPA AQS 2025` y siguen siendo sintéticos.
PostgreSQL se leyó desde la vista existente en la instancia privada de prueba,
con transacción REPEATABLE READ READ ONLY; las 100 filas son del seed DEMO.

Los snapshots completos están conservados bajo `E/datos/<snapshot_id>/`, sin
SQLite auxiliar ni datasets en Git. La extracción/validación EPA tomó 123.850 s
y la primera transferencia HDFS nativa con réplica 2 tomó 52.305 s. Son tiempos
de esta ejecución, no una comparación de rendimiento Hive/Spark ni un benchmark
controlado del equipo.

## Pruebas sin Docker y diagnóstico nativo

Se ejecutaron antes de que Docker estuviera disponible. Usan los binarios oficiales
extraídos de la misma imagen, con dos DataNodes reales y puertos distintos.
**Estos resultados no acreditan contenedores Docker.**

| Comprobación | Resultado | Evidencia |
|---|---|---|
| Contrato/adaptadores/estructura | 30 PASS | `E/pruebas/unitarias-final.log` |
| Regresiones históricas Spark, sin modificar pruebas | 138 PASS, 268.016 s | `E/spark/regresiones-spark.log` |
| Suite HDFS/Hive fixture | 30 PASS, 0 FAIL, 0 SKIP | `E/pruebas/832c3ba02f38450d98b1e6e8e556c3c0/resultados.json` |
| Suite HDFS/Hive EPA | 28 PASS, 0 FAIL, 2 SKIP explícitos | `E/pruebas/2bacc84361524824ba5a64ee2812a10f/resultados.json` |
| Spark HDFS fixture | PASS, 12 filas / 5 sensores, S01 coincide | `E/spark/fixture-nativo.json` |
| Spark HDFS EPA | PASS, 500000 filas / 63 sensores, S01 coincide | `E/spark/epa-nativo.json` |
| JDBC standalone con JRE DBeaver 25.0.5.1 | PASS, driver Hive 4.0.1, 12 filas | `E/hive/jdbc-dbeaver.json` |
| Exportación PostgreSQL disponible | PASS, 100 sintéticas / 0 eventos | `E/datos/pg_demostracion_20261201/manifiesto.json` |

La suite completa verifica mkdir/put/ls/cat/get/rm, SHA-256 de recuperación,
ruta inexistente, UUID diferentes, 2 réplicas por bloque, caída real de DN2 y
lectura íntegra con un solo nodo, recuperación a dos réplicas y reinicio de los
cinco servicios con datos/catálogo conservados. En EPA se omitieron explícitamente
caída/reinicio porque ya se habían probado con fixture; esos casos son SKIP.
El RAW EPA tuvo 14 bloques con dos ubicaciones por bloque, cero bloques perdidos
y corruptos. La capacidad nativa reportada de 294.80 GiB suma dos veces el mismo
filesystem; no representa dos discos físicos.

Resultados Hive contra referencia independiente:

| Consulta | Fixture | EPA |
|---|---|---|
| H01 | 5 grupos, cantidades 3/3/2/2/2 | 63 sensores; suma 500000 |
| H02 | DEMO-SA, 3, desempate correcto | EPA-01-073-1010-88101-3, 8746 |
| H03 | 15.0000000000 °C y 59.0000000000 °F | 0 filas: no hay temperatura canónica |
| H04 | 2 zonas, 3 eventos sintéticos | 7 zonas, 10 eventos DEMO |
| H05 | 9 grupos; intervalo Jan1 suma 8 | 21169 grupos diarios; suma 500000 |

Se contrastaron además filtros temporales `[desde,hasta)`, zona, naturaleza y
ventana sin resultados. Las pruebas unitarias comprueban entrada vacía con
esquema, nulos, JSON inválido, precisión, coordenadas, IDs, duplicados, calidad
y rechazo de publicación alterada. La muestra controla los valores esperados
conocidos, además de comparar dos implementaciones.

## Estado del despliegue Docker

La instalación inicial estaba bloqueada: no había Docker Engine/Compose, ni
requisitos rootless, y sudo requería autenticación. Javier instaló Engine y
Compose y agregó su usuario al grupo docker. Se usó un proceso nuevo con `sg
docker` sin cerrar VS Code ni cambiar permisos del socket.
Versiones detectadas: Docker Engine 29.10.1, Compose 5.8.1.
Los resultados finales de contenedores se detallan a continuación.

### Resultados definitivos HDFS/Hive en Compose

| Ejecución | Resultado | Evidencia autoritativa |
|---|---|---|
| Fixture, incluida caída y reinicio de cinco servicios | **31 PASS, 0 FAIL, 0 SKIP** | `E/pruebas/464d9f73c76741a090a40984af0fff3f/resultados.json` |
| EPA 500000, H01–H05 y cinco filtros H05 | **29 PASS, 0 FAIL, 2 SKIP** | `E/pruebas/5b28b4642d8447feaafae89391df5a86/resultados.json` |
| Eventos PG sin filas | PASS, H04 devuelve cero filas | `E/hive/pg-eventos-vacio.json` |

Los dos SKIP EPA son caída y reinicio, ejecutados en la suite fixture del mismo
clúster, con EPA ya almacenado. No se presentan como PASS en la suite EPA.
Los conteos posteriores al reinicio son 12/3 para fixture y 500000/10 para EPA.
Se comprobó además el filtro `sintetico=true`, junto con false, zona, intervalo
y ausencia de coincidencias. H01–H05 obtuvieron los resultados de la tabla anterior
también dentro de Docker: 63 sensores EPA, ganador con 8746 lecturas, H03 vacío,
7 zonas con eventos DEMO y 21169 grupos diarios. Sus TSV y controles JSON están
junto a los resultados de cada ejecución.

`E/hive/carga-compose-*.json` conserva los manifiestos publicados. La transferencia
EPA con réplica 2 tomó 119.423 s. `E/hive/suites-compose-finales.json` identifica
estas dos suites y el control PG. Los intentos fallidos de la sección siguiente
se mantienen para auditoría y no reemplazan estos resultados posteriores.

### Spark consumiendo HDFS Docker

Dos comprobaciones PASS con PySpark 4.0.1 y JRE privado 17.0.21.1+2:

- `E/spark/fixture-compose.json`: 12 filas, 5 sensores, S01 suma 12.
- `E/spark/epa-compose.json`: **500000 filas, 63 sensores, S01 suma 500000**.

Ambas leen `hdfs://127.0.0.1:8020/smartcity/curated/mediciones/<snapshot_id>`;
los archivos de entrada reportados son HDFS, no rutas locales. El esquema y el
resultado S01 se validan contra el contrato de Javier y la referencia independiente.
`E/spark/origen-hdfs-compose.txt` registra los DataNodes Docker del origen.
Se ejecutó Spark en el host Linux usando las IP privadas de los DataNodes; esto
no promete esa conectividad en Docker Desktop u otro sistema operativo.

Para contener memoria se pausaron únicamente HiveServer2/Metastore, manteniendo
HDFS activo. El control `E/hive/rechazo-servicio-detenido.json` confirmó que una
consulta con HS2 detenido falla, sin resultados inventados. Un bloque finally
restauró ambos servicios y esperó respuesta Hive antes de finalizar con código 0.
Las 138 regresiones Spark se ejecutaron previamente con los mismos PySpark/JRE,
sin modificar ninguno de sus archivos. No se realizó aquí el benchmark de un millón.

### Cierre técnico, JDBC e interfaces

- Cinco contenedores en ejecución, dos DataNodes y **29 bloques con dos
  ubicaciones distintas por bloque** en el fsck completo de `/smartcity`.
  Cero bloques perdidos/corruptos; `E/entorno/cierre-tecnico.json` y
  `E/hdfs/fsck-final.txt` conservan el resultado.
- HDFS: 58 directorios, 16 archivos, **249346037 bytes lógicos** y
  **498692074 bytes con réplica**, según `conteo-final.txt` y `du-final.txt`.
  Son 15 archivos de datos/manifiestos de los tres snapshots y un archivo propio
  de un intento fallido, conservado para inspección. No son 16 fuentes reales.
- `E/hive/jdbc-dbeaver-compose.json`: PASS, 12 filas, Hive JDBC 4.0.1 y JRE
  DBeaver 25.0.5.1. Se contrastaron extremos decimales exactos -0.125000 y
  68.000000. El gateway temporal terminó antes de publicar el reporte PASS.
- NameNode `http://127.0.0.1:9870/`, HS2 web `http://127.0.0.1:10002/` y
  WebHDFS del Parquet EPA respondieron HTTP 200 después de restaurar los servicios;
  `E/entorno/http-final.json` y el listado JSON acreditan los endpoints.
  No se inventaron capturas ni se modificó el workspace de DBeaver.
- Versiones ejecutadas dentro de los contenedores: Hadoop 3.3.6, Hive 4.0.1,
  OpenJDK 1.8.0_342-b07. Host Ubuntu 24.04.2 LTS, Python 3.12.3, 15 GiB de RAM,
  sin swap. Java Spark privado: 17.0.21.1+2. Java global no fue sustituido.
- Medición final del stack: aproximadamente 1.66 GiB; durante Hive se registraron
  aproximadamente 1.85 GiB. Son mediciones puntuales, no máximos garantizados.
  Imagen de 2.77 GB con capas compartidas, cinco volúmenes de aproximadamente
  870 MB en total, incluido staging/temporales. El caché de construcción se
  conservó; sus capas compartidas no deben sumarse como espacio físico único.

La interfaz gráfica queda preparada para la revisión personal de Javier/Dylan
con los diez SQL expandidos, el jar verificado y la guía. La conexión JDBC real
se probó; no se afirma haber hecho clic en Test Connection en la aplicación.
Estado vigente: 30 unitarias PASS, 138 regresiones Spark PASS, 60 casos HDFS/Hive
Compose PASS y 2 SKIP explícitos; dos consumos Spark HDFS, JDBC, PG vacío y los
endpoints web PASS. Los FAIL históricos se identifican abajo con su corrección.

## Incidencias corregidas y límites de interpretación

- `DEBUG=WARN` heredado activaba depuración JDWP de Hive y suspendía su inicio.
  Se elimina DEBUG solo de los hijos nativos; no se cambia la sesión del usuario.
- Dos DataNodes nativos compartían el PID por defecto: ahora tienen rutas e
  identidades propias; la parada verifica ejecutable y marca JVM antes de señalizar.
- Las notificaciones HMS necesitaban autorización de su cliente: proxy limitado
  al host HiveServer2, sin deshabilitar la autorización general del metastore.
- La primera prueba JDBC conectó correctamente, pero falló al cerrar un hilo Java
  no daemon. Se corrigió el cierre del hijo temporal; el reporte PASS definitivo
  se publica después de cerrar. El archivo `jdbc-dbeaver-inicial-limpieza-fallida`
  es un intento histórico fallido, no el resultado vigente, aunque su reporte
  prematuro contenga el estado inicial PASS.
- BuildKit registró errores de sesión al construir cinco objetivos idénticos.
  Se conservó el intento, se detuvo solo ese build y se construye una imagen
  compartida una sola vez antes de `compose up --no-build`.
- El primer inicio Docker de HS2 rechazó `hive.root.logger` como argumento
  HiveConf. La variante por propiedad JVM `INFO,console` produjo un error de
  appender en stdout: la suite `93201f91bc72493a90d0be8bacc31557` registró FAIL
  en el conteo aunque la fila era 12. Se quitó la personalización del logger,
  conservando la salida sin filtrarla para esconder errores. Los logs internos
  usan `/data/tmp`; el PID de Hive tiene un directorio transitorio por arranque
  para evitar confundir el PID antiguo con el nuevo wrapper del contenedor.
- Un diagnóstico `hive --version` con el heap heredado de servidor terminó con
  código 137 durante una consulta. Los clientes Beeline se limitan a 256 MiB;
  los diagnósticos Java adicionales se ejecutan después y con heap acotado.
- El intento `d0d9a2c9303143aaa3246cf7e686ca50` marcó FAIL al comparar el CAT
  durante la caída: el cliente recuperó el contenido, pero su WARN de reintento
  salió mezclado por stdout. Se agregaron configuraciones Log4j 1 (Hadoop) y
  Log4j 2 (Hive) con destino stderr y se actualizó una sola imagen compartida.
  No se filtró el texto para hacer pasar la comparación ni se borraron bloques.
- Otro intento terminó con código 137 en fsck mientras compartía el límite del
  NameNode con un cliente de heap 256 MiB. El controlador limita ahora clientes
  HDFS a 128 MiB, Beeline a 256 MiB y mantiene separado el heap del servidor.
  El fsck EPA posterior verificó 14 bloques con dos réplicas, sin reconstruir
  contenedores para ese ajuste del cliente.
- Advertencias de bindings SLF4J y ResourceWarning de sockets de PySpark quedaron
  en logs; no causaron fallos en las 138 pruebas históricas.

BLOCKED de cobertura de fuentes: temperatura **real**, eventos **observados** y
segunda fuente **real independiente** no están disponibles en estos snapshots;
Edward debe aportar sus exportaciones/procedencia. Los controles sintéticos y
las consultas vacías no acreditan esas fuentes. El ensayo de un millón Spark
pertenece a otro bloque. DBeaver gráfico se deja listo para revisión personal:
se probó su controlador/JRE por JDBC, no se inventaron clics ni capturas.

## Reproducir y revisar evidencia

Comandos completos de instalación/carga: [README](../../hadoop/README.md).
Cada ejecución de la suite produce un directorio UUID nuevo. Los archivos de
salida no se sobrescriben. Para comparar un snapshot conservado con un backend
nuevo, use el mismo directorio de datos con un clúster vacío de este proyecto;
para publicar en el mismo clúster, use un nuevo snapshot_id y recree el manifiesto
mediante el exportador, sin editarlo manualmente.

```bash
python -m unittest discover -s hadoop/pruebas -p 'test_*.py' -v
python -m hadoop.cluster verificar
python -m hadoop.pruebas.integracion --snapshot "$SMARTCITY_DATOS"
python -m hadoop.probar_spark --snapshot "$SMARTCITY_DATOS" \
  --salida "$SMARTCITY_EVIDENCIA/spark-repeticion.json"
git status --short --branch
git diff --check
```

Los hashes iniciales de los 204 archivos versionados están en
`E/git/archivos-base-sha256.json`. La auditoría final debe conservar todos salvo
el cambio explícito de `.gitignore`. Los logs completos permanecen fuera de Git.

## Inventario de entrega

Archivo existente modificado: `.gitignore` (exclusiones locales de Hadoop).

Archivos nuevos:

- `docs/hadoop/arquitectura_hdfs_hive.md`
- `docs/hadoop/consultas_hive.md`
- `docs/hadoop/defensa_dylan.md`
- `docs/hadoop/guia_dbeaver_hdfs.md`
- `docs/hadoop/integracion_sprint2.md`
- `docs/hadoop/validacion_sprint2.md`
- `hadoop/.dockerignore`
- `hadoop/.env.example`
- `hadoop/README.md`
- `hadoop/__init__.py`
- `hadoop/carga.py`
- `hadoop/cluster.py`
- `hadoop/compose.yaml`
- `hadoop/config/core-site.xml`
- `hadoop/config/hdfs-site.xml`
- `hadoop/config/hive-log4j2.properties`
- `hadoop/config/hive-site.xml`
- `hadoop/config/log4j.properties`
- `hadoop/config/mapred-site.xml`
- `hadoop/datos_muestra/eventos.jsonl`
- `hadoop/datos_muestra/lecturas.jsonl`
- `hadoop/docker/Dockerfile`
- `hadoop/docker/servicio.sh`
- `hadoop/exportar_postgres.py`
- `hadoop/hive.py`
- `hadoop/hive/consultas/H01.sql`
- `hadoop/hive/consultas/H02.sql`
- `hadoop/hive/consultas/H03.sql`
- `hadoop/hive/consultas/H04.sql`
- `hadoop/hive/consultas/H05.sql`
- `hadoop/hive/esquema.sql`
- `hadoop/ingesta.py`
- `hadoop/probar_jdbc.py`
- `hadoop/probar_spark.py`
- `hadoop/pruebas/integracion.py`
- `hadoop/pruebas/test_datos.py`
- `hadoop/referencia.py`
- `hadoop/requirements-spark.txt`
- `hadoop/requirements.txt`
- `hadoop/scripts/control.sh`
- `hadoop/scripts/preparar_runtime_local.py`
