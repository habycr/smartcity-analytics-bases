# Cierre integral en Ubuntu

Herramientas de Javier para integrar y verificar la entrega de Edward. El código
proviene de `origin/feature/sprint2-etl` (`e920e01`), revisado contra
`origin/development` (`500610e`). La autorización de Fabio se recibió expresamente
para los cambios funcionales descritos en el diff aislado; sus pruebas históricas
se conservan. No se ejecuta push, PR, merge hacia development ni acción sobre Azure.

Los datos, entornos y evidencias deben quedar fuera de Git. Todos los destinos de
extracción, restauración, snapshot y publicación deben ser nuevos. Los ejemplos
requieren ajustar variables a rutas reales; no repetir una carga sobre un ID existente.
`sg docker -c 'COMANDO'` permite usar el grupo Docker en una sesión VS Code anterior.

## Entornos

Python 3.12 y Java 17 para PySpark 4.0.1. Hadoop/Hive conserva Java 8 de su imagen.
No modificar Java de DBeaver ni `.venv` del sprint 1. Instalar dos entornos separados:

```bash
export REPO=/home/javier/Documentos/GitHub/smartcity-cierre-integral
export CIERRE=/ruta/externa/nueva
mkdir "$CIERRE"
cd "$REPO"
python3 -m venv "$CIERRE/venv-hadoop"
"$CIERRE/venv-hadoop/bin/python" -m pip install -r cierre/requirements-hadoop.txt
python3 -m venv "$CIERRE/venv-dashboard"
"$CIERRE/venv-dashboard/bin/python" -m pip install -r cierre/requirements-dashboard.txt
export JAVA_HOME=/ruta/privada/java17
export PATH="$JAVA_HOME/bin:$PATH"
export PYSPARK_PYTHON="$CIERRE/venv-hadoop/bin/python"
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_SUBMIT_ARGS='--driver-memory 1536m --conf spark.memory.fraction=0.4 pyspark-shell'
export SMARTCITY_EVIDENCIA="$CIERRE/evidencias"
mkdir "$SMARTCITY_EVIDENCIA"
export SMARTCITY_BACKEND=compose SMARTCITY_PROJECT=smartcity_hadoop_s2
```

Las dependencias Arrow/PyMongo de Hadoop y Dashboard tienen versiones distintas;
no combinarlas en un solo entorno. Java 17 puede obtenerse como JRE privado desde
Adoptium; el informe registra URL y SHA-256 reales. No se requieren instalaciones
globales. Comprobar `free -h`, `df -h`, versiones y servicios antes de procesar volumen.

## Recepción y restauración

```bash
"$CIERRE/venv-hadoop/bin/python" -m cierre.recepcion \
  --recepcion /home/javier/Escritorio --salida "$SMARTCITY_EVIDENCIA/recepcion.json"
```

Para extraer con la misma validación (destinos inexistentes):

```bash
export REC=/home/javier/Escritorio
export EXTRAIDOS="$CIERRE/recibidos"
mkdir "$EXTRAIDOS"
"$CIERRE/venv-hadoop/bin/python" - <<'PY2'
import os
from pathlib import Path
from cierre.recepcion import extract, EXPECTED
rec=Path(os.environ['REC']); root=Path(os.environ['EXTRAIDOS'])
for name,folder in [('SmartCity_Kit_Javier_Cierre_Integral.zip','kit'),
                    ('smartcity_datos_final_v1.tar.gz','datos'),
                    ('smartcity_fuentes_originales.tar.gz','fuentes')]:
    extract(rec/name,root/folder,EXPECTED[name])
PY2
```

`cierre.recepcion.inspect/extract` rechaza hashes incorrectos, rutas peligrosas,
enlaces y destinos previos, y comprueba espacio antes de extraer. El respaldo
Mongo no es un TAR: inspeccionar con `mongorestore --dryRun --verbose` y restaurar
sin `--drop`, remapeando `smartcity_defensa.*` a `smartcity_final_v1.*` solo después
de verificar que el destino esté vacío. Utilizar una instancia y URI autorizadas.

En esta máquina, el servicio Mongo instalado 8.0.34 rechazó el nombre del kernel
Ubuntu 7.0.0 basado en upstream 7.0.14. Se usó 8.0.38 privado, puerto loopback 27018,
datos propios y caché WiredTiger 0,5 GiB; el servicio y los datos anteriores quedaron
intactos. No se desactivó la comprobación de compatibilidad. La explicación oficial
está en [MongoDB Production Notes](https://www.mongodb.com/docs/manual/administration/production-notes/).

```bash
export SMARTCITY_MONGO_URI=mongodb://127.0.0.1:27018/
export MONGO_URI="$SMARTCITY_MONGO_URI"
export SMARTCITY_MONGO_DB=smartcity_final_v1
mongorestore --uri="$SMARTCITY_MONGO_URI" --gzip \
  --archive=/home/javier/Escritorio/smartcity_mongo_final.archive.gz \
  --nsInclude='smartcity_defensa.*' --nsFrom='smartcity_defensa.*' \
  --nsTo='smartcity_final_v1.*' --numInsertionWorkersPerCollection=2
mongosh "${SMARTCITY_MONGO_URI}${SMARTCITY_MONGO_DB}" --quiet --file mongo/indices/crear_indices.js
"$CIERRE/venv-hadoop/bin/python" mongo/conciliar_catalogo.py \
  --catalogo postgres/datos_muestra/sensor.csv --bd "$SMARTCITY_MONGO_DB"
```

## RAW, recuperación y ETL directo HDFS

Inspeccionar el clúster existente; no reconstruirlo ni eliminar volúmenes. Para
transferencias de 2,4 GB, los límites anteriores de 512/384/384 MiB causaron OOM.
La configuración corregida reserva límites de 1 GiB por NameNode/DataNode; no son
RAM preasignada. `docker update --memory 1g --memory-swap 1g CONTENEDOR` permite
aplicarlos en caliente a los tres servicios existentes. Verificar RAM disponible.
No ejecutar simultáneamente etapas masivas ni dos clientes Beeline dentro de HS2.

```bash
export BASE=/ruta/externa/dataset-extraido
export RAW_MONGO=edward_mongo_final_ubuntu_v3
export RAW_EXTRA=edward_extra_final_ubuntu_v1
export SID=edward_s2_final_ubuntu_v1
export ETL=/ruta/durable/nueva/etl_hdfs_ubuntu_v1
sg docker -c '"$CIERRE/venv-hadoop/bin/python" -m hadoop.cluster verificar'
sg docker -c '"$CIERRE/venv-hadoop/bin/python" -m etl.hdfs subir-raw --local "$BASE/raw_mongo" --snapshot-id "$RAW_MONGO"'
sg docker -c '"$CIERRE/venv-hadoop/bin/python" -m etl.hdfs subir-raw --local "$BASE/raw_extra" --snapshot-id "$RAW_EXTRA"'
sg docker -c '"$CIERRE/venv-hadoop/bin/python" -m etl.hdfs recuperar-raw --local "$BASE/recuperado_mongo" --snapshot-id "$RAW_MONGO"'
sg docker -c '"$CIERRE/venv-hadoop/bin/python" -m etl.hdfs recuperar-raw --local "$BASE/recuperado_extra" --snapshot-id "$RAW_EXTRA"'
"$CIERRE/venv-hadoop/bin/python" -m spark.etl \
  --raw "hdfs://127.0.0.1:8020/smartcity/raw/fuentes/$RAW_MONGO" \
  --extra "hdfs://127.0.0.1:8020/smartcity/raw/fuentes/$RAW_EXTRA" \
  --salida "$ETL" --min-lecturas 1000000 --master 'local[2]'
"$CIERRE/venv-hadoop/bin/python" -m cierre.validar_etl --etl "$ETL" \
  --comparar "$BASE/etl_local" --salida "$SMARTCITY_EVIDENCIA/arrow.json"
"$CIERRE/venv-hadoop/bin/python" -m cierre.conciliar_spark --etl "$ETL" \
  --windows "$BASE/etl_local" --salida "$SMARTCITY_EVIDENCIA/except-all.json"
```

El cliente host usa las IP de DataNodes accesibles en el bridge Linux y
`dfs.client.use.datanode.hostname=false`; se verifica la entrada `hdfs://` y los
archivos leídos. Si esa red no está disponible, el cliente temporal de
`etl/Dockerfile.spark` es una alternativa; no se afirma que se haya construido o
usado cuando la ejecución fue en el host. Spark `local[2]` no acredita varios hosts.

## Curated, Hive y publicaciones

```bash
sg docker -c '"$CIERRE/venv-hadoop/bin/python" -m etl.hdfs publicar --local "$ETL" --snapshot-id "$SID"'
sg docker -c '"$CIERRE/venv-hadoop/bin/python" -m hadoop.hive esquema --snapshot-id "$SID" --salida "$SMARTCITY_EVIDENCIA/esquema.tsv"'
for q in H01 H02 H03 H04 H05; do
  export Q_CIERRE="$q"
  sg docker -c '"$CIERRE/venv-hadoop/bin/python" -m hadoop.hive "$Q_CIERRE" --snapshot-id "$SID" --salida "$SMARTCITY_EVIDENCIA/$Q_CIERRE.tsv"' || break
done
"$CIERRE/venv-hadoop/bin/python" -m cierre.validar_hive_edward \
  --etl "$ETL" --evidencia "$SMARTCITY_EVIDENCIA"
export RUNS=/ruta/durable/nueva/runs_ubuntu_v1
"$CIERRE/venv-hadoop/bin/python" -m etl.cierre_local \
  --etl "$ETL" --runs "$RUNS" --snapshot-id "$SID" --master 'local[2]'
```

El control Hive es el auxiliar multipart de Edward, conservado con su autoría.
Las publicaciones se generan de nuevo; no se editan manifiestos Windows ni se
reaprueban rutas de otra población. S10 conserva el estado histórico `PENDIENTE`
para S02/S08 cuando falta su publicación; con publicaciones válidas consolida las
nueve consultas como `COMPLETADO`. Esto conserva la prueba histórica de Fabio.

## PostgreSQL y pruebas

El DSN compartido requiere un rol autorizado; nunca inventar credenciales. El
cierre permite un PostgreSQL privado con datos EPA reales y catálogo versionado.
`cierre.preparar_postgres` requiere socket Unix con `data/PG_VERSION`, propietario
`cierre_owner` y tablas vacías: carga dos millones EPA por COPY por lotes, sin DEMO,
instala mejoras, refresca vistas y crea lector/publicador separados. No reemplaza
la validación ni autorización de la instancia compartida del equipo.

Para reproducir el clúster privado desde cero, usar un directorio nuevo y un
puerto/socket libres. Estos comandos crean únicamente esa instancia; no usan
el servicio compartido ni `sudo`. La autenticación local `trust` queda limitada
al socket dentro del directorio privado del usuario, sin escucha TCP:

```bash
mkdir -m 700 "$CIERRE/postgres-privado"
/usr/lib/postgresql/16/bin/initdb -D "$CIERRE/postgres-privado/data" \
  --username=cierre_owner --encoding=UTF8 --no-locale \
  --auth-local=trust --auth-host=reject
/usr/lib/postgresql/16/bin/pg_ctl -D "$CIERRE/postgres-privado/data" \
  -l "$CIERRE/postgres-privado/servidor.log" \
  -o "-k $CIERRE/postgres-privado -p 55442 -c listen_addresses='' -c shared_buffers=128MB -c work_mem=8MB" start
export PG_CIERRE_OWNER="host=$CIERRE/postgres-privado port=55442 user=cierre_owner dbname=postgres"
psql -X -v ON_ERROR_STOP=1 --dbname="$PG_CIERRE_OWNER" -f postgres/01_schema.sql
# La prueba histórica requiere tablas vacías; ejecutarla antes de la carga EPA.
psql -X -v ON_ERROR_STOP=1 --dbname="$PG_CIERRE_OWNER" -f postgres/pruebas_integridad.sql
"$CIERRE/venv-hadoop/bin/python" -m cierre.preparar_postgres \
  --socket "$CIERRE/postgres-privado" --etl "$ETL" \
  --salida "$SMARTCITY_EVIDENCIA/postgres-carga-epa-real.json"
export SMARTCITY_PG_DSN="host=$CIERRE/postgres-privado port=55442 user=cierre_lector dbname=postgres"
"$CIERRE/venv-dashboard/bin/python" -m cierre.postgres_real --etl "$ETL" \
  --salida "$SMARTCITY_EVIDENCIA/postgres-epa-control-independiente.json"
"$CIERRE/venv-dashboard/bin/python" -m hadoop.pruebas.postgres_dashboard \
  --salida "$SMARTCITY_EVIDENCIA/postgres-dashboard-epa-real.json"
for sql in verificar_sprint2.sql pruebas_sprint2.sql pruebas_sprint2_adicionales.sql; do
  psql -X -v ON_ERROR_STOP=1 --dbname="$PG_CIERRE_OWNER" -f "postgres/$sql" || break
done
psql -X -v ON_ERROR_STOP=1 --dbname="$PG_CIERRE_OWNER" -f cierre/particionamiento.sql
export PG_EXPORT=/ruta/durable/nueva/pg_export_ubuntu_v1
sg docker -c '"$CIERRE/venv-hadoop/bin/python" -m etl.export_pg_hdfs --salida "$PG_EXPORT" --snapshot-id pg_epa_cierre_ubuntu_v1 --publicar-hdfs'
```

No ejecutar `pruebas_integridad.sql` después de la carga: exige tablas vacías.
Los scripts Sprint 2 prueban casos sintéticos transaccionales con `ROLLBACK`
sobre la base EPA y conservan su población. Las secuencias pueden avanzar.
El control `cierre.postgres_real` compara los dos millones EPA mediante huellas
multiconjunto y Q01–Q10 con expectativas independientes para catálogo completo,
zona, zona inexistente y límites del primer día UTC. No deduce corrección de un
código de salida sin aserciones de contenido.

`cierre/particionamiento.sql` copia cien mil observaciones reales a un esquema
propio con particiones mensuales y verifica contenido; no reemplaza ni modifica
`public.medicion`. El benchmark usa otra tabla TEMP sin índices y mide la carga
por separado. La variante Spark persistida mide preparación por separado.

```bash
"$CIERRE/venv-hadoop/bin/python" -m unittest discover -s hadoop/pruebas -p 'test_*.py' -v
"$CIERRE/venv-hadoop/bin/python" -m unittest discover -s spark/pruebas -p 'test_*.py' -v
"$CIERRE/venv-hadoop/bin/python" -m unittest discover -s tests/spark -p 'test_*.py' -v
"$CIERRE/venv-dashboard/bin/python" -m unittest discover -s tests/integracion -p 'test_*.py' -v
# La prueba histórica PG requiere este Parquet genuino en su ruta original.
# Prepararlo solo si no existe ya una aprobación; no reemplazar la anterior.
if [ ! -e "$REPO/spark/salidas/dashboard-demo/aprobados.json" ]; then
  "$CIERRE/venv-hadoop/bin/python" -m app.prepare_spark_demo \
    --salida "$REPO/spark/salidas/dashboard-demo"
fi
SMARTCITY_TEST_POSTGRES=1 "$CIERRE/venv-dashboard/bin/python" -m unittest discover -s app/tests -p 'test_*.py' -v
"$CIERRE/venv-dashboard/bin/python" -m unittest discover -s pruebas/cierre -p 'test_*.py' -v
```

La suite PostgreSQL original limita `initdb` a 30 segundos. Un timeout se registra
como fallo de preparación, no como aprobación de las ocho pruebas dependientes;
repetirla con el disco libre de cargas. No se cambian pruebas para ocultar fallos.
Las pruebas de contrato con mocks se distinguen de las conexiones reales.

## Dashboard conectado y benchmark

```bash
export SMARTCITY_MODE=conectado SMARTCITY_TIMEOUT=60
export STREAMLIT_THEME_BASE=dark
export SMARTCITY_HIVE_HOST=127.0.0.1 SMARTCITY_HIVE_PORT=10000
export SMARTCITY_HIVE_DB="smartcity_$SID"
export SMARTCITY_HIVE_QUERIES="$REPO/hadoop/hive/dashboard"
export SMARTCITY_SPARK_INPUT="$ETL/curated/lecturas"
export SMARTCITY_SPARK_INPUT_FORMAT=parquet SMARTCITY_SPARK_SNAPSHOT="$SID"
export SMARTCITY_SPARK_RUNS="$RUNS" SMARTCITY_SPARK_APPROVED="$RUNS/aprobados.json"
export SMARTCITY_SPARK_PYTHON="$CIERRE/venv-hadoop/bin/python" SMARTCITY_SPARK_TIMEOUT=600
# SMARTCITY_PG_DSN: establecer en privado usando rol lector autorizado.
"$CIERRE/venv-dashboard/bin/python" -m streamlit run app/streamlit_app.py \
  --server.address 127.0.0.1 --server.port 8501
# Otra terminal, mismo entorno:
"$CIERRE/venv-dashboard/bin/python" -m cierre.dashboard_ui --salida "$SMARTCITY_EVIDENCIA/ui.json"
"$CIERRE/venv-hadoop/bin/python" -m cierre.benchmark --etl "$ETL" \
  --salida "$SMARTCITY_EVIDENCIA/benchmark.json" --master 'local[2]'
```

El proveedor curated agrega lotes Arrow para presentación; los diez análisis y
el ETL se calculan en PySpark. No mezcla PostgreSQL y Mongo como poblaciones nuevas.
Los KPIs no combinan fuentes/unidades incompatibles. Los datos SIM no reciben
coordenadas inventadas y los activos/inactivos provienen solo del catálogo PG.
Las publicaciones con filtros distintos se muestran como históricas, no como
recálculos. La evidencia de esta ejecución y sus limitaciones están en el informe
fechado de `docs/`; los comandos anteriores son procedimientos, no resultados PASS.

## Publicador PostgreSQL y comprobaciones gráficas

Solo se publican en el esquema SQL los siete agregados permitidos por el contrato
histórico: S01/S03/S04/S05/S06/S09/S10. S02/S08 y el detalle S07 se conservan como
publicaciones de archivos; no se amplía silenciosamente el CHECK de Fabio ni se
intenta insertar un millón de resultados en su publicador acotado.

```bash
"$CIERRE/venv-dashboard/bin/python" -m cierre.publicar_postgres \
  --socket "$CIERRE/postgres-privado" --runs "$RUNS" \
  --salida "$SMARTCITY_EVIDENCIA/postgres-publicaciones-spark-reales.json"
sg docker -c '"$CIERRE/venv-hadoop/bin/python" -m cierre.publicar_hdfs --runs "$RUNS" --snapshot-id "$SID" --salida "$SMARTCITY_EVIDENCIA/spark-publicaciones-hdfs.json"'
"$CIERRE/venv-hadoop/bin/python" -m cierre.spark_hdfs --snapshot-id "$SID" \
  --salida "$SMARTCITY_EVIDENCIA/spark-lectura-curated-hdfs.json"
"$CIERRE/venv-dashboard/bin/python" -m cierre.hive_dashboard --etl "$ETL" \
  --salida "$SMARTCITY_EVIDENCIA/hive-dashboard-matriz.json"
# Con Streamlit conectado ya iniciado en el puerto indicado:
"$CIERRE/venv-dashboard/bin/python" -m cierre.visual_conectado \
  --url http://127.0.0.1:8501 --browser /usr/bin/google-chrome \
  --salida "$SMARTCITY_EVIDENCIA/visual-conectado"
```

`cierre.publicar_postgres` comprueba contenido real, idempotencia y conflicto;
crea además un rol **solo en el clúster privado** con permiso de cabecera pero sin
INSERT de detalle, para provocar y verificar rollback transaccional. No concede
escritura sobre mediciones ni utiliza un rol de la instancia compartida.
`cierre.dashboard_ui` ejecuta las 35 consultas por widgets, navegación y tres
recálculos PySpark reales (S02/S08/S05). Los recorridos visuales y AppTest son
complementarios. `visual_conectado` bloquea peticiones externas y captura mapa,
anchos y dominios; no simula un clic manual en DBeaver.

El tema oscuro se fija en el entorno de Streamlit: la paleta original de tarjetas
y gráficos está pensada para ese contraste. No se modificaron el CSS ni la
disposición para corregir el tema claro predeterminado del navegador de pruebas.
Las capturas iniciales claras se conservaron y el recorrido se repitió en oscuro.

## Binarios privados usados en este host

Solo para un `CIERRE` nuevo y con espacio suficiente; estos comandos no cambian
Java global, DBeaver ni el servicio Mongo instalado. Los hashes corresponden a
los archivos efectivamente verificados en esta ejecución.

```bash
mkdir "$CIERRE/java17"
curl --fail --location \
  'https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.21.1%2B2/OpenJDK17U-jre_x64_linux_hotspot_17.0.21.1_2.tar.gz' \
  --output "$CIERRE/java17/jre.tar.gz"
printf '%s  %s\n' '5a092a0bc21de4c3d855480edd7945be9cfe157b38cdb84dac280511893bb009' "$CIERRE/java17/jre.tar.gz" | sha256sum --check
tar -xzf "$CIERRE/java17/jre.tar.gz" -C "$CIERRE/java17"
export JAVA_HOME="$CIERRE/java17/jdk-17.0.21.1+2-jre"
export PATH="$JAVA_HOME/bin:$PATH"
mkdir "$CIERRE/mongodb-bin" "$CIERRE/mongodb-data"
curl --fail --location \
  'https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2404-8.0.38.tgz' \
  --output "$CIERRE/mongodb-bin/mongodb.tgz"
printf '%s  %s\n' '2885d4382bd47b96bfaf3edc7dec0ef44463e3e2a79479f584d20deb6182cda9' "$CIERRE/mongodb-bin/mongodb.tgz" | sha256sum --check
tar -xzf "$CIERRE/mongodb-bin/mongodb.tgz" -C "$CIERRE/mongodb-bin"
"$CIERRE/mongodb-bin/mongodb-linux-x86_64-ubuntu2404-8.0.38/bin/mongod" \
  --dbpath "$CIERRE/mongodb-data" --bind_ip 127.0.0.1 --port 27018 \
  --wiredTigerCacheSizeGB 0.5 --logpath "$CIERRE/mongod.log" \
  --pidfilepath "$CIERRE/mongodb.pid" --fork
```

PostgreSQL 16, Docker Engine/Compose, MongoDB Database Tools (`mongorestore`),
`mongosh` y Chrome ya estaban disponibles y se inspeccionaron; no se instalaron
paquetes globales para reemplazarlos. Si falta uno, preparar esa dependencia
local antes del comando que la usa. No aplicar estos arranques sobre puertos,
directorios o bases ajenas. El respaldo Mongo recibido se conserva intacto.

Para revisar la instancia de esta sesión con sus rutas exactas:

```bash
cd /home/javier/Documentos/GitHub/smartcity-cierre-integral
source /tmp/smartcity-cierre-20261202/dashboard-entorno.sh
sg docker -c 'docker ps'
"$CIERRE/venv-hadoop/bin/python" -m pip check
"$CIERRE/venv-dashboard/bin/python" -m pip check
curl --fail http://127.0.0.1:8501/_stcore/health
```

El informe y los resultados nuevos son durables en
`/home/javier/Documentos/SmartCity_Cierre_Integral_20261202`; `/tmp` contiene solo
la instalación y los procesos privados de la sesión. Las rutas del entorno
copiado son registro de esa sesión, no una instalación portable tras reiniciar.
