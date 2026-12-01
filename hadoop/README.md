# Hadoop, HDFS y Hive — Sprint 2

Componente de almacenamiento y consultas de Dylan, integrado con los contratos
de Edward y el Spark de Javier. El dashboard corresponde a Fabio. Esta entrega
no cambia las bases ni las consultas históricas de los otros componentes.

Cinco servicios: NameNode, dos DataNodes con volúmenes distintos, metastore Derby
persistente y HiveServer2. Hadoop 3.3.6 / Hive 4.0.1 / Java 8u342 de la imagen
oficial fijada por digest. Hive ejecuta MapReduce **local** sobre datos HDFS;
no hay YARN, ejecución distribuida de Hive ni alta disponibilidad del NameNode.
Dos contenedores en una computadora son dos nodos lógicos, no dos hosts físicos.

Los resultados efectivamente comprobados, y cualquier bloqueo, están en
[validación](../docs/hadoop/validacion_sprint2.md). La existencia de este Compose
no acredita su ejecución; consulte esa matriz antes de presentar resultados.

## Reproducir en Ubuntu

Requisitos del host: Python 3.12 con `venv`, Docker Engine y plugin Compose v2
operativos, red para descargar la imagen (~1.15 GB comprimida), unos 6 GB libres
para imágenes/estado/datos y al menos 4 GB de memoria disponible para el stack y sus clientes CLI.
Spark y el navegador necesitan memoria adicional.
La primera extracción puede necesitar más espacio temporal. Verifique recursos
antes de iniciar. Docker debe poder usarse desde su sesión; no cambie permisos
del socket a acceso público. Instalación: [guía oficial Ubuntu](https://docs.docker.com/engine/install/ubuntu/).
No necesita instalar Java en el host para Hive/HDFS en contenedores.

Desde la raíz del repositorio:

```bash
python3 --version
docker compose version
docker info
free -h
df -h . /tmp "$HOME"
python3 -m venv .venv-hadoop
source .venv-hadoop/bin/activate
python -m pip install -r hadoop/requirements.txt
export SMARTCITY_BACKEND=compose
export SMARTCITY_PROJECT=smartcity_hadoop_s2
export SMARTCITY_EVIDENCIA="$HOME/Documentos/SmartCity_Evidencias_Sprint2_Hadoop/ejecucion_$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$SMARTCITY_EVIDENCIA"
python -m unittest discover -s hadoop/pruebas -p 'test_*.py' -v
python -m hadoop.cluster iniciar --construir
python -m hadoop.cluster verificar
```

El nombre del proyecto aísla los recursos. El controlador verifica contexto
Docker local y etiquetas de recursos antes de usarlos. Rechaza colisiones con
recursos ajenos. `iniciar --construir` construye una sola imagen compartida.
`iniciar` reutiliza la imagen existente, espera dos nodos y salida normal
de Safe Mode; no fuerza su desactivación. No ejecute el backend nativo a la vez
en estos puertos.

Si acaba de conceder a su usuario pertenencia al grupo Docker y VS Code sigue
con grupos antiguos, puede abrir una terminal mediante `sg docker`, exportar
allí las variables anteriores y continuar. No se necesita reiniciar Docker ni
cambiar los permisos del socket.

### Muestra conocida y pruebas completas

Elija un directorio y snapshot nuevos en cada publicación. Los comandos rechazan
destinos existentes; no borran ni reemplazan datos para conseguir un resultado.

```bash
export SMARTCITY_DATOS="$SMARTCITY_EVIDENCIA/datos/fixture_hadoop_v1"
python -m hadoop.ingesta --lecturas hadoop/datos_muestra/lecturas.jsonl \
  --eventos hadoop/datos_muestra/eventos.jsonl --snapshot-id fixture_hadoop_v1 \
  --salida "$SMARTCITY_DATOS"
python -m hadoop.carga --snapshot "$SMARTCITY_DATOS"
python -m hadoop.hive esquema --snapshot-id fixture_hadoop_v1
python -m hadoop.pruebas.integracion --snapshot "$SMARTCITY_DATOS"
python -m hadoop.hive H05 --snapshot-id fixture_hadoop_v1 \
  --desde 2025-01-01T00:00:00Z --hasta 2025-01-02T00:00:00Z
```

La prueba completa detiene **nuestro** DataNode 2, comprueba lectura íntegra con
un nodo, recupera ambas réplicas y reinicia nuestros cinco servicios para
comprobar persistencia del catálogo y los datos. No la ejecute mientras un
compañero usa este mismo proyecto. Solo elimina su propio archivo de prueba
en `/smartcity/pruebas/hdfs_operaciones/<UUID>`; conserva evidencia y directorios.
`--sin-caida --sin-reinicio` omite esas dos pruebas y registra SKIP.

### Datos disponibles de Mongo y PostgreSQL

La muestra de 12 lecturas y 3 eventos es enteramente sintética. Para la población
existente de integración (sin descargar fuentes, regenerar ni escribir bases):

```bash
export SMARTCITY_MONGO_URI=mongodb://127.0.0.1:27017
python -m hadoop.ingesta --mongo-base smartcity_integracion \
  --snapshot-id epa_integracion_20261201 --salida "$SMARTCITY_EVIDENCIA/datos/epa_integracion_20261201"
python -m hadoop.carga --snapshot "$SMARTCITY_EVIDENCIA/datos/epa_integracion_20261201"
python -m hadoop.hive esquema --snapshot-id epa_integracion_20261201
python -m hadoop.pruebas.integracion \
  --snapshot "$SMARTCITY_EVIDENCIA/datos/epa_integracion_20261201" --sin-caida --sin-reinicio
```

Esos nombres dependen de la base disponible: consulte el manifiesto, no asuma un
conteo. Mongo usa cursor ordenado y comprueba conteos antes/después; requiere
fuente sin escritores y **no** promete aislamiento snapshot ante cambios de
valores. Las lecturas EPA y los eventos DEMO se contabilizan por separado.

PostgreSQL es una alternativa, nunca se concatena con el snapshot Mongo:

```bash
# Defina SMARTCITY_PG_DSN en su sesión con el acceso autorizado a la vista.
python -m hadoop.exportar_postgres --snapshot-id pg_exportacion_v1 \
  --salida "$SMARTCITY_EVIDENCIA/datos/pg_exportacion_v1"
# O consumir un COPY CSV con las 12 columnas y cabecera exacta:
python -m hadoop.exportar_postgres --csv /ruta/exportacion.csv \
  --snapshot-id pg_csv_v1 --salida "$SMARTCITY_EVIDENCIA/datos/pg_csv_v1"
```

El acceso PostgreSQL usa `REPEATABLE READ READ ONLY`, cursor de servidor y tiempos
máximos. No crea vistas ni modifica roles/datos. La ausencia de eventos produce
tabla vacía con esquema real; un `sintetico=NULL` se rechaza, no se inventa.

### Spark sobre HDFS

Instale dependencias separadas del sprint 1 y use Java 17 (Spark 4.0.1), sin
reemplazar el Java de Hive. Si no dispone de Java 17, puede extraer un JRE oficial
en un directorio propio y verificar su SHA-256 de proveedor.

```bash
python -m pip install -r hadoop/requirements-spark.txt
# JRE privado, sin instalar ni cambiar Java global (directorio nuevo):
export SMARTCITY_JAVA="$SMARTCITY_EVIDENCIA/java17"
mkdir "$SMARTCITY_JAVA"
curl -fL 'https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.21.1%2B2/OpenJDK17U-jre_x64_linux_hotspot_17.0.21.1_2.tar.gz' \
  -o "$SMARTCITY_JAVA/jre.tar.gz"
echo "5a092a0bc21de4c3d855480edd7945be9cfe157b38cdb84dac280511893bb009  $SMARTCITY_JAVA/jre.tar.gz" | sha256sum -c -
mkdir "$SMARTCITY_JAVA/runtime"
tar -xzf "$SMARTCITY_JAVA/jre.tar.gz" --strip-components=1 -C "$SMARTCITY_JAVA/runtime"
export JAVA_HOME="$SMARTCITY_JAVA/runtime"
export PYSPARK_PYTHON="$PWD/.venv-hadoop/bin/python"
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_SUBMIT_ARGS='--driver-memory 512m pyspark-shell'
# En este equipo se libera memoria pausando SOLO Hive; HDFS sigue operativo.
(
  set -e
  trap 'docker compose -p "$SMARTCITY_PROJECT" -f hadoop/compose.yaml up -d --no-build metastore hiveserver2' EXIT
  docker compose -p "$SMARTCITY_PROJECT" -f hadoop/compose.yaml stop hiveserver2 metastore
  python -m hadoop.probar_spark --snapshot "$SMARTCITY_DATOS" \
    --salida "$SMARTCITY_EVIDENCIA/spark-fixture.json"
  python -m unittest discover -s spark/pruebas -p 'test_*.py' -v
)
python -m hadoop.cluster verificar
```

Para el backend Compose se recomienda ejecutar el cliente Spark dentro de la
misma red Docker: el RPC de host responde, pero los bloques se anuncian con IP
de los DataNodes. En Linux con Docker Engine bridge esas IP pueden ser accesibles
desde el host; no se garantiza para Docker Desktop/rootless. No publique puertos
de todos los DataNodes ni cambie los contratos para esconder esta diferencia.
La prueba requiere archivos `hdfs://`, valida todas las filas y compara S01 con
una referencia independiente. Spark sigue en `local[2]`; no acredita ejecutores
distribuidos ni la validación final de un millón.

## Operación, diagnóstico y conservación

```bash
python -m hadoop.cluster hdfs dfsadmin -report
python -m hadoop.cluster hdfs dfsadmin -safemode get
python -m hadoop.cluster hdfs fsck /smartcity -files -blocks -locations
python -m hadoop.cluster hdfs dfs -ls -R /smartcity
python -m hadoop.cluster hdfs dfs -du -s -h /smartcity
docker compose -p "$SMARTCITY_PROJECT" -f hadoop/compose.yaml ps
docker compose -p "$SMARTCITY_PROJECT" -f hadoop/compose.yaml logs --tail 100
python -m hadoop.cluster detener
python -m hadoop.cluster iniciar
```

`detener` conserva los cinco volúmenes. No use `down -v`, `prune`, reformateo ni
elimine `current/VERSION`. Si existe estado sin VERSION o esquema Derby inválido,
revise los logs y restaure un respaldo propio con los servicios detenidos.
Un metastore Derby admite un único servidor; los clientes acceden por Thrift.
Una migración a PostgreSQL para metastore sería otro cambio coordinado.

Errores comunes: Docker ausente/sin permisos → completar instalación y sesión;
Safe Mode → revisar los dos registros y bloques, esperar salida normal; falta de
RAM → pausar servicios **de este proyecto** cuando no se usen, revisar OOM, sin
interrumpir procesos ajenos; snapshot existente → usar nuevo ID; calidad inválida
→ revisar RAW/rechazos y corregir en el ETL de origen con trazabilidad.

### Diagnóstico nativo opcional

Este backend usa Hadoop/Hive auténticos de la misma imagen, dos procesos DN con
almacenamiento y UUID propios y puertos distintos. Permite verificar contratos
si Docker está bloqueado; **no acredita red/volúmenes/contendedores Docker**.

```bash
python -m hadoop.scripts.preparar_runtime_local --help
python -m hadoop.scripts.preparar_runtime_local --destino /ruta/externa/runtime
export SMARTCITY_BACKEND=local
export SMARTCITY_HADOOP_RUNTIME=/ruta/externa/runtime
export SMARTCITY_HADOOP_STATE=/ruta/externa/estado
python -m hadoop.cluster iniciar
```

Use ubicaciones persistentes fuera del repositorio. `/tmp` sirve para diagnóstico
y reinicios de servicios, pero puede desaparecer al reiniciar Ubuntu. No es un
respaldo duradero. El instalador verifica digest y capas; `--reanudar` conserva
y verifica las capas ya descargadas. No requiere sudo.

Guías: [arquitectura](../docs/hadoop/arquitectura_hdfs_hive.md),
[consultas](../docs/hadoop/consultas_hive.md),
[contratos e integración](../docs/hadoop/integracion_sprint2.md),
[DBeaver/navegador](../docs/hadoop/guia_dbeaver_hdfs.md),
[defensa](../docs/hadoop/defensa_dylan.md).

## Compatibilidad con el dashboard integrado (PR #6)

La configuración actual de HiveServer2 usa Thrift **NOSASL**, compatible con el
transporte del adaptador original de Fabio. JDBC/Beeline/DBeaver deben añadir
`;auth=noSasl` a su URL. Compose monta `config/hive-site.xml` en HiveServer2:
los cambios de configuración no requieren reconstruir la imagen.

Las consultas parametrizadas del dashboard están en `hadoop/hive/dashboard/`.
Configurar `SMARTCITY_HIVE_QUERIES` con su ruta absoluta y `SMARTCITY_HIVE_DB`
con la base del snapshot; no usar el directorio `hadoop/hive/consultas/` en ese
adaptador. Los SQL originales y el CLI siguen disponibles para CLI/DBeaver.

La sustitución `hive.variable.substitute` está desactivada por defecto para
preservar literales PyHive. `Cluster.hive()` la activa únicamente dentro de su
propia sesión CLI para ejecutar los SQL originales con `hivevar`.

Las transferencias Docker verifican SHA-256 y eliminan únicamente su archivo
UUID en `finally`. No se limpian temporales antiguos ni volúmenes; una limpieza
fallida se informa y nunca sustituye la excepción original de la operación.
Una operación HDFS puede haber terminado antes de que falle su limpieza: el
error no autoriza sobrescribir ni repetir una carga sobre el mismo destino.

Véanse los contratos, evidencias, comandos Ubuntu y límites de aceptación en
[compatibilidad_dashboard_sprint2.md](../docs/hadoop/compatibilidad_dashboard_sprint2.md).
