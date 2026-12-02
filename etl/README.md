# Sprint 2 Edward — guía de implementación y defensa

Aplicar el parche sobre el ZIP `development (2)` compartido el 1 de diciembre de 2026, o sobre una rama basada en ese estado. No reemplaza los módulos de los demás. Si `git apply --check` falla sobre un development posterior, resolver diferencias con los compañeros; no forzar ni sustituir todo el repositorio. La entrega implementa código, no evidencia de una ejecución en servicios que no se tienen disponibles.

## 1. Git (PowerShell en Windows)

Desde la raíz del repositorio real (no el ZIP descomprimido):

```powershell
git status --short
git switch development
git pull --ff-only origin development
git switch -c feature/sprint2-etl
```

Si hay cambios no guardados, guardarlos en una rama/commit antes del cambio. No descartar trabajo ajeno. Descarga y extrae el paquete en Descargas, y ajusta esta ruta **una sola vez**:

```powershell
$patch = "$HOME\Downloads\Sprint2_Edward\aplicar_sprint2.patch"
git apply --check "$patch"
if ($LASTEXITCODE -ne 0) { throw 'El parche no coincide con development; no aplicar a la fuerza' }
git apply "$patch"
git status --short
```

`archivos/` del paquete es una copia para revisar; si aplicaste el parche no copies de nuevo. Verifica `etl/README.md`, `spark/etl.py`, `spark/consultas/S02.py`, `spark/consultas/S08.py`. Las demás consultas Spark, el modelo Mongo, las tablas PostgreSQL y el controlador Hadoop se conservan. Los cambios pequeños del publicador/catálogo son intencionales; el consolidado S10 considera ahora estas consultas implementadas, aunque pueden carecer de publicación.

## 2. MongoDB y datos EPA (Windows PowerShell)

Trabaja con MongoDB 8.0 o el servidor que ya usaste. No borres bases. `smartcity_defensa` es un ejemplo; cambia por la base que realmente contiene tus lecturas. Si usas autenticación, configura `MONGO_URI` en `.env` (ignorado por Git), no la publiques ni pases credenciales en capturas.

```powershell
Get-Service MongoDB
mongosh "mongodb://127.0.0.1:27017/" --quiet --eval 'db.adminCommand({listDatabases:1,nameOnly:true}).databases'
$env:SMARTCITY_DB = "smartcity_defensa"
$env:MONGO_URI = "mongodb://127.0.0.1:27017/"
$mongoUrl = "$($env:MONGO_URI)$($env:SMARTCITY_DB)"
mongosh "$mongoUrl" --quiet --eval 'db.lecturas.aggregate([{$group:{_id:{variable:"$variable",sintetico:"$sintetico",fuente:"$fuente"},cantidad:{$sum:1}}}]).toArray()'
mongosh "$mongoUrl" --quiet --eval 'printjson({lecturas:db.lecturas.countDocuments({}),eventos:db.eventos.countDocuments({}),alertas:db.alertas.countDocuments({}),incidentes:db.incidentes.countDocuments({})})'
```

La primera agregación puede tardar con millones de documentos. Si el servicio no está ejecutándose, inicia el servicio local con permisos adecuados. Si ya hay ≥1M de lecturas únicas y las colecciones requeridas, **omite la carga**. La guía histórica del equipo informa 500k en `smartcity_integracion` y 1M en otra base de benchmark, no asumir que esos datos existen en tu PC.

Instala solo dependencias Mongo en Windows; Spark se puede ejecutar en WSL/Ubuntu para evitar problemas de Hadoop nativo de Windows. Usa tu entorno existente o crea `.venv` si no lo tienes:

```powershell
py -3.12 -m venv .venv
$py = ".\.venv\Scripts\python.exe"
& $py -m pip install -r requirements.txt
$base = "datos/generados/edward_s2_v1"
New-Item -ItemType Directory -Force $base | Out-Null
Get-ChildItem datos/reales
```

Archivos esperados: `hourly_88101_2025.zip`, `hourly_81102_2025.zip` (**81102**, PM10), `aqs_sites.zip`, `aqs_monitors.zip`. Si hay que cargar, inicializa los validadores **solo si faltan colecciones** en la base seleccionada:

```powershell
mongosh "$mongoUrl" --file mongo/01_colecciones.js
```

Si necesitas ampliar EPA ejecuta por separado. Las rutas de catálogo son las del repo; idealmente usa el catálogo de tu PostgreSQL real exportado, con `id_sensor,id_ubicacion`. El CSV existente es un catálogo de muestra de 1528 sensores, no se garantiza que cubra ambos ZIP por completo. `--limite-reales` es por invocación y cuenta filas válidas antes de upsert; la carga no duplica IDs ya presentes. Si no se alcanza el volumen, solicitar catálogo completo a Dylan; no inventar sensor_id ni desactivar validador.

```powershell
& $py mongo/carga.py --archivo datos/reales/hourly_88101_2025.zip --catalogo postgres/datos_muestra/sensor.csv --bd $env:SMARTCITY_DB --limite-reales 1000000 --lote 2000 --reporte "$base/carga_pm25.json"
& $py mongo/carga.py --archivo datos/reales/hourly_81102_2025.zip --catalogo postgres/datos_muestra/sensor.csv --bd $env:SMARTCITY_DB --limite-reales 1000000 --lote 2000 --reporte "$base/carga_pm10.json"
```

Solo si necesitas generar eventos/alertas/incidentes demostrativos en tu propia base local (no datos oficiales, usa la base de la URI, upsert idempotente):

```powershell
mongosh "$mongoUrl" --file mongo/04_generar_demostraciones.js
```

No uses `mongo/carga/muestra.js` de la carpeta antigua: no comparte exactamente el contrato `fecha_utc`. No borres lecturas ni colecciones. Vuelve a medir conteos.

## 3. Extraer Mongo y añadir fuentes (Windows, sin Hadoop)

Detén las cargas/escrituras concurrentes durante la exportación. La ruta de salida tiene que ser nueva; no se sobrescribe. Los cuatro JSONL conservan el BSON original y el sobre de intercambio normalizado. El catálogo de ubicaciones aporta coordenadas verificables; si usas un CSV más completo de PostgreSQL, ajusta `--ubicaciones`.

```powershell
& $py -m etl.export_mongo --bd $env:SMARTCITY_DB --ubicaciones postgres/datos_muestra/ubicacion.csv --salida "$base/raw_mongo"
& $py -m etl.fuentes --salida "$base/raw_extra" --cache datos/reales/noaa --semilla 506 --dias 30
& $py -m etl.medir_fuentes --datos datos/reales --salida "$base/tamanos_originales.json"
& $py -m etl.verificar_mongo --bd $env:SMARTCITY_DB --salida "$base/mongo_q01_q10.json"
Get-Content "$base/raw_mongo/manifiesto.json"
Get-Content "$base/raw_extra/manifiesto.json"
```

Para prueba rápida en una ruta nueva agrega `--limite 1000` a export_mongo y ejecuta Spark sin mínimo de volumen. Para pruebas sin red, `etl.fuentes --sin-noaa` genera solo simulación; esto NO satisface la segunda fuente. El script descarga 2024 y 2025 de NOAA ISD para LaGuardia; si el sitio está temporalmente caído, coloca manualmente CSV oficiales con los nombres de `docs/fuentes.md` en el caché y repite con otra ruta de salida. No uses los ZIP EPA como segunda fuente.

## 4. Preparar Spark (WSL2 Ubuntu o Ubuntu de la defensa)

Se recomienda Linux/WSL para Spark/Hadoop: el `Cluster` de Dylan exige socket Docker Unix y no admite el named pipe de Windows. Los raw de Mongo se pueden exportar en Windows y procesar directamente desde el repo en WSL (ruta `/mnt/c/...`). No necesitas exponer Mongo a la red de WSL. Si ya tienes Ubuntu, también puedes hacer toda la fase Mongo en Ubuntu cambiando `$py` por `python` y las variables PowerShell por `export`. Para Spark usa Java 17 y PySpark 4.0.1; no reemplaces Java 8 de Hive.

En Ubuntu/WSL, abre la raíz del mismo repo (por ejemplo `cd /mnt/c/Users/TU_USUARIO/.../smartcity-analytics-bases`). Para mejor I/O en Ubuntu nativo, puedes copiar raw a un directorio local de Linux con espacio disponible y ajustar BASE. Instala Java/Python con permisos correspondientes si faltan:

```bash
java -version
python3 --version
# Si faltan paquetes, en Ubuntu 24.04:
# sudo apt update && sudo apt install openjdk-17-jdk python3-venv
python3 -m venv .venv-spark
source .venv-spark/bin/activate
python -m pip install -r etl/requirements.txt
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64  # ajustar si tu JDK está en otra ruta
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$PWD/.venv-spark/bin/python"
export PYSPARK_SUBMIT_ARGS='--driver-memory 4g pyspark-shell'  # reducir si RAM insuficiente, aumentar solo con RAM disponible
python -c 'import pyspark; print(pyspark.__version__)'
BASE=datos/generados/edward_s2_v1
python -m pip freeze > "$BASE/versiones_spark.txt"
```

Para 1–2M lecturas deja espacio suficiente para ZIP, RAW (JSONL incluye original), Parquet, spill Spark y copias HDFS con dos réplicas; mide tu espacio. `local[2]` aprovecha dos hilos en una máquina, no acredita clúster multinodo Spark. No uses `collect()` para extraer un millón de registros; el ETL solo recoge resúmenes de baja cardinalidad.

## 5. Prueba determinista ANTES de los millones

```bash
python -m unittest discover -s tests/spark -p 'test_edward.py' -v
python -m unittest discover -s tests/integracion -p 'test_mongo_hive.py' -v
python -m etl.fixture --salida datos/generados/edward_fixture/raw
python -m spark.etl --raw datos/generados/edward_fixture/raw --salida datos/generados/edward_fixture/etl
cat datos/generados/edward_fixture/etl/calidad.json
python -m spark.cli --consulta S02 --entrada datos/generados/edward_fixture/etl/curated/eventos --formato parquet
python -m spark.cli --consulta S08 --entrada datos/generados/edward_fixture/etl/curated/eventos --formato parquet
```

Esperado: `entrada=7`, `aceptados=2`, `rechazados=4`, `duplicados=1`; dos eventos. El valor negativo PM2.5 se conserva. Si ya existe destino, usa otro ID (no borres resultados para ocultar fallos). Si falla, conserva traceback y `calidad.json`.

## 6A. Ejecución local completa (Hadoop aún no operativo)

```bash
python -m spark.etl --raw "$BASE/raw_mongo" --extra "$BASE/raw_extra" --salida "$BASE/etl_local" --min-lecturas 1000000
cat "$BASE/etl_local/calidad.json"
CURATED="$BASE/etl_local/curated"
SID=edward_s2_local_v1
```

Requiere ≥1M **aceptadas**, no solo entrada; `calidad.json` registra entrada/aceptados/rechazados/duplicados y fuentes. Confirma que Mongo exportó ≥500k y al menos 100 MB de dataset, comparando también el inventario original y RAW sin sumar réplicas. El modo local no prueba Hadoop. Puede servir para desarrollar y mostrar las consultas de Javier/Fabio. Si falla por condiciones originales EPA mixtas, no quitar la validación: revisar unidad original y acordar series separadas con Javier.

## 6B. HDFS directo (entorno de Dylan)

En Ubuntu o WSL con Docker operativo. Esta fase puede hacerse en la computadora de Dylan/Fabio con el mismo código y raw. No duplicar servicios si su clúster ya está iniciado. Ver `hadoop/README.md`. Define variables para el controlador (usa proyecto existente autorizado, no otro nombre que choque con puertos):

```bash
export SMARTCITY_BACKEND=compose
export SMARTCITY_PROJECT=smartcity_hadoop_s2
export SMARTCITY_EVIDENCIA="$HOME/smartcity-evidencias/edward_s2_hdfs_v1"
mkdir -p "$SMARTCITY_EVIDENCIA"
python3 -m venv .venv-hadoop
.venv-hadoop/bin/python -m pip install -r hadoop/requirements.txt
.venv-hadoop/bin/python -m hadoop.cluster iniciar --construir
.venv-hadoop/bin/python -m hadoop.cluster verificar
.venv-hadoop/bin/python -m etl.hdfs subir-raw --local "$BASE/raw_mongo" --snapshot-id edward_mongo_v1
.venv-hadoop/bin/python -m etl.hdfs subir-raw --local "$BASE/raw_extra" --snapshot-id edward_extra_v1
.venv-hadoop/bin/python -m hadoop.cluster hdfs dfs -ls /smartcity/raw/fuentes/edward_mongo_v1
.venv-hadoop/bin/python -m hadoop.cluster hdfs dfs -ls /smartcity/raw/fuentes/edward_extra_v1
```

`hadoop/cluster.py` requiere socket Unix, red local y evidencia fuera del repo; el Compose del equipo tiene 2 DataNodes y puertos de NameNode 8020/9870. Para que Spark no dependa de rutas de DataNodes del host, este paquete incluye imagen de cliente Spark con Java 17, **sin modificar** el Compose de Dylan. Conecta un contenedor temporal a la misma red. La construcción descarga dependencias; no se probó aquí. El directorio BASE debe existir dentro del repo. En Linux si las salidas quedan propiedad de root, corrige propiedad solo sobre el nuevo directorio de salida, si tu administrador lo autoriza.

```bash
docker build -f etl/Dockerfile.spark -t smartcity-spark-etl:4.0.1 etl
docker network inspect "${SMARTCITY_PROJECT}_smartcity" >/dev/null
docker run --rm --network "${SMARTCITY_PROJECT}_smartcity" \
  --mount "type=bind,source=$PWD,target=/project,readonly" \
  --mount "type=bind,source=$PWD/$BASE,target=/work" \
  -e HADOOP_USER_NAME=hive -e 'PYSPARK_SUBMIT_ARGS=--driver-memory 4g pyspark-shell' \
  smartcity-spark-etl:4.0.1 \
  --raw hdfs://namenode:8020/smartcity/raw/fuentes/edward_mongo_v1 \
  --extra hdfs://namenode:8020/smartcity/raw/fuentes/edward_extra_v1 \
  --salida /work/etl_hdfs --min-lecturas 1000000
```

`HADOOP_USER_NAME=hive` se limita al stack académico de Dylan con autenticación simple. No usar contra clústeres ajenos o productivos. Alternativamente, si Dylan usa su backend local nativo y los DataNodes son alcanzables desde el host (ver su README), ejecuta en `.venv-spark` cambiando `--raw`/`--extra` a `hdfs://127.0.0.1:8020/...`. Si falla la ruta a los DataNodes, no uses `file://` como si fuera HDFS; utiliza la red Docker o el modo de recuperación abajo. El mismo ETL procesa rutas locales o HDFS; no hay que cambiar una línea del código.

Publica curated **después** de revisar que `calidad.json` dice COMPLETADO y las entradas reales indican `hdfs://`. El resultado se almacena primero localmente para validación y luego se publica en las rutas de Dylan para Hive. El ID debe ser nuevo:

```bash
cat "$BASE/etl_hdfs/calidad.json"
.venv-hadoop/bin/python -m etl.hdfs publicar --local "$BASE/etl_hdfs" --snapshot-id edward_s2_hdfs_v1
.venv-hadoop/bin/python -m hadoop.hive esquema --snapshot-id edward_s2_hdfs_v1
.venv-hadoop/bin/python -m hadoop.hive H01 --snapshot-id edward_s2_hdfs_v1
.venv-hadoop/bin/python -m hadoop.hive H03 --snapshot-id edward_s2_hdfs_v1
.venv-hadoop/bin/python -m hadoop.hive H04 --snapshot-id edward_s2_hdfs_v1
.venv-hadoop/bin/python -m hadoop.cluster hdfs dfs -du -s -h /smartcity/curated/mediciones/edward_s2_hdfs_v1
CURATED="$BASE/etl_hdfs/curated"
SID=edward_s2_hdfs_v1
```

También ejecutar H02/H05 según Dylan. H01 suma todas las lecturas aceptadas; H03 debe mostrar temperatura NOAA y SIM separadas; H04 coincide con S02 al sumar coordenadas por zona/fuente/naturaleza. El script de prueba `hadoop.pruebas.integracion` original espera el layout de snapshot PyArrow de Dylan, no el de Spark de Edward; no declarar ese test como PASS para este nuevo layout. Conservar stdout/Hive y contrastar conteos de `calidad.json`.

### 6C. Alternativa HDFS de recuperación verificada (cuando Spark directo no puede conectar)

```bash
.venv-hadoop/bin/python -m etl.hdfs recuperar-raw --local "$BASE/recuperado_mongo" --snapshot-id edward_mongo_v1
.venv-hadoop/bin/python -m etl.hdfs recuperar-raw --local "$BASE/recuperado_extra" --snapshot-id edward_extra_v1
python -m spark.etl --raw "$BASE/recuperado_mongo" --extra "$BASE/recuperado_extra" --salida "$BASE/etl_recuperado" --min-lecturas 1000000
```

Verifica SHA-256 byte a byte contra origen; acredita subir/recuperar HDFS y ETL posterior local, **no** lectura directa distribuida de Spark. Usa otro ID al publicar. No sustituye la prueba 6B final.

## 7. S02, S08 y compatibilidad Javier

Después de elegir `CURATED` y `SID` (6A o 6B), ejecuta desde la raíz con `.venv-spark` activa. S02/S08 consumen **eventos**; S01 y las demás consultas de lecturas consumen `lecturas`.

```bash
python -m spark.cli --consulta S02 --entrada "$CURATED/eventos" --formato parquet --datos sinteticos
python -m spark.cli --consulta S08 --entrada "$CURATED/eventos" --formato parquet --datos sinteticos
python -m spark.cli --consulta S01 --entrada "$CURATED/lecturas" --formato parquet
python -m spark.cli --consulta S03 --entrada "$CURATED/lecturas" --formato parquet --variable pm25 --granularidad mes --datos reales
python -m spark.cli --consulta S09 --entrada "$CURATED/lecturas" --formato parquet --anio-base 2024 --anio-comparacion 2025 --variable temperatura --zona-id NOAA-72503014732 --datos reales
python -m spark.cli --consulta S04 --entrada "$CURATED/lecturas" --formato parquet --variable-x vehiculos --variable-y pm25 --granularidad hora --zona-id SIM-Z001 --datos sinteticos
```

NOAA tiene dos años potenciales (comprobar celdas comunes); el escenario SIM también. EPA solo 2025 no acredita S09 real. No unir NOAA con EPA por fecha solamente. S02 cuenta eventos explícitos por zona y coordenadas; los sintéticos sin geografía aparecen por zona con latitud/longitud NULL. S08 agrupa por categoría/severidad. S02 y S08 se separan por procedencia/naturaleza. El resultado de S04 sobre SIM es una asociación del generador, no causalidad real.

## 8. Publicar para el dashboard de Fabio (mismo contrato existente)

```bash
RUNS="$BASE/runs_$SID"
python -m spark.exportar --consulta S02 --entrada "$CURATED/eventos" --formato parquet --datos sinteticos --salida "$RUNS" --run-id s02-v1 --snapshot-id "$SID"
python -m spark.exportar --consulta S08 --entrada "$CURATED/eventos" --formato parquet --datos sinteticos --salida "$RUNS" --run-id s08-v1 --snapshot-id "$SID"
python -m spark.exportar --consulta S01 --entrada "$CURATED/lecturas" --formato parquet --salida "$RUNS" --run-id s01-v1 --snapshot-id "$SID"
cat "$RUNS/s02-v1/manifiesto.json"
cat "$RUNS/s08-v1/manifiesto.json"
python -m etl.aprobar --runs "$RUNS" --run-id s02-v1 --run-id s08-v1 --run-id s01-v1
python -m spark.exportar --consulta S10 --publicaciones "$RUNS" --run-origen s02-v1 --run-origen s08-v1 --run-origen s01-v1 --salida "$RUNS" --run-id s10-v1 --snapshot-id "$SID"
python -m etl.aprobar --runs "$RUNS" --run-id s10-v1
```

Aprobar solo después de verificar los resultados. S10 muestra otras consultas `SIN_PUBLICACION` hasta que Javier/Fabio publiquen sus runs con el mismo SID; no mezclar snapshots. Para ver la integración, configura el entorno Streamlit. Ejecuta en la máquina donde Mongo esté accesible y PG/Hive según configuración de equipo. Para ver publicaciones desde Windows, usa ruta absoluta Windows, `SMARTCITY_MODE=conectado`, `SMARTCITY_MONGO_URI` y `SMARTCITY_MONGO_DB`, `SMARTCITY_SPARK_RUNS` y `SMARTCITY_SPARK_APPROVED`. Para recalcular bajo demanda, usa Ubuntu con `.venv-spark`:

```bash
export SMARTCITY_MODE=conectado
export SMARTCITY_MONGO_URI=mongodb://127.0.0.1:27017/
export SMARTCITY_MONGO_DB=smartcity_defensa  # sustituir por base real accesible
export SMARTCITY_SPARK_RUNS="$PWD/$RUNS"
export SMARTCITY_SPARK_APPROVED="$PWD/$RUNS/aprobados.json"
export SMARTCITY_SPARK_INPUT="$PWD/$CURATED/lecturas"
export SMARTCITY_SPARK_INPUT_FORMAT=parquet
export SMARTCITY_SPARK_SNAPSHOT="$SID"
export SMARTCITY_SPARK_PYTHON="$PWD/.venv-spark/bin/python"
export SMARTCITY_SPARK_TIMEOUT=600
# Si se dispone de Hive, configurar según app/dashboard.env.example y docs/hadoop/.
python3 -m venv .venv-dashboard
.venv-dashboard/bin/python -m pip install -r app/requirements.txt
.venv-dashboard/bin/python -m streamlit run app/streamlit_app.py --server.address 127.0.0.1
```

Nota: `.venv-dashboard/` ignorado por el parche. Si el compañero tiene entorno existente, reutilizarlo. En http://127.0.0.1:8501 elegir Conectado, Apache Spark, S02/S08. Ajustar naturaleza a Simulado y quitar filtros globales de fecha/zona/fuente si se publicaron sin esos filtros; si el tablero muestra HISTÓRICO, significa que no coinciden filtros, no que el cálculo esté mal. Para recalcular S02/S08 en Conectado, el adaptador busca `eventos` como hermano de `lecturas`. En Demo no hay Parquet de eventos del nuevo ETL; usa Conectado y snapshots etiquetados. No se modifica el resumen de KPIs conectado que hoy Fabio obtiene principalmente de PostgreSQL: Fabio debe incorporar las nuevas fuentes desde curated/publicaciones, validar mapa y KPIs. El parche integra las dos consultas en el centro de consultas, no acredita todos los KPIs conectados.

## 9. PostgreSQL (opcional para tu parte, coordinación con Dylan)

El script existente `hadoop.exportar_postgres` exporta vista `public.vw_exportacion_hdfs`, de forma independiente de Mongo. Puedes convertir un CSV de esa vista con columnas exactas `id_observacion,sensor_id,zona_id,tipo_sensor,variable,valor,unidad,fecha_utc,fuente,sintetico,latitud,longitud`:

```bash
python -m etl.export_postgres_csv --csv /ruta/exportacion.csv --salida "$BASE/raw_pg"
.venv-hadoop/bin/python -m etl.hdfs subir-raw --local "$BASE/raw_pg" --snapshot-id edward_pg_v1
```

Procesar con el mismo ETL en snapshot distinto, **nunca** como `--extra` del Mongo EPA (posible doble conteo). Pedir CSV de catálogo de ubicaciones actualizado si faltan coordenadas. Si no tienes acceso a PostgreSQL, registra pendiente de coordinación, no inventes exportación. Los archivos del usuario EPA no están incluidos en el parche.

## 10. Cierre y evidencia antes de push

Guardar fuera de Git datasets, raw y parquet masivos. Conserva resultados pequeños revisados (logs, calidad y manifiestos redactados si hay rutas privadas) según acuerdo del equipo. Ejecuta:

```bash
python -m unittest discover -s tests/spark -p 'test_edward.py' -v
python -m unittest discover -s spark/pruebas -p 'test_*.py' -v
python -m unittest discover -s tests/integracion -p 'test_mongo_hive.py' -v
git diff --check
git status --short
```

Documentos: `docs/fuentes.md`, `docs/calidad.md`, `docs/contrato_sprint2.md`; revisar fuentes y decisiones, completar evidencia real de mínimo 100MB/500k Mongo/1M Spark, dos fuentes, prueba HDFS, Q01-Q10 y S02/S08. Agregar reflexión AF y AC al informe. Hacer prueba cruzada con Javier/Fabio/Dylan. Si se detecta error, no declarar listo antes de arreglarlo. Revisa que no haya ZIP/CSV grandes ni credenciales en `git status`:

```bash
git add etl spark/etl.py spark/consultas/S02.py spark/consultas/S08.py spark/cli.py spark/exportar.py spark/publicacion.py spark/reporte_consolidado.py spark/pruebas/test_s05_s10.py app/adapters/spark.py app/adapters/spark_live.py app/catalog.py docs/fuentes.md docs/calidad.md docs/contrato_sprint2.md tests/spark/test_edward.py .gitignore
git diff --cached --stat
git commit -m "feat: ETL Mongo HDFS y limpieza Spark sprint 2"
git push -u origin feature/sprint2-etl
```

Abre PR hacia `development`. No empujes directamente a development. Si la rama se llama distinto, cambia el push. Si el development avanzó, coordina rebase/merge antes del PR; no hagas force push.

## Evidencia disponible de elaboración (no ejecución final)

Se inspeccionaron los cuatro archivos compartidos y el código de los otros miembros. Se verificó sintaxis Python y se ejecutaron 4 pruebas nuevas sin Spark, y 7 pruebas de contrato existentes de Mongo/Hive. Se omitió la prueba Spark y una prueba BSON por ausencia de PySpark/PyMongo; el intento de pip no encontró distribuciones en el entorno. No se tuvo MongoDB/HDFS del usuario, ZIP EPA ni descarga NOAA. No se afirma que la ejecución de 1M ni el nuevo dashboard hayan pasado. El código queda listo para ejecutar y verificar con los comandos anteriores. Si la prueba mínima falla, compartir traceback completo y `calidad.json` antes de ejecutar millones.
