# Compatibilidad Hadoop/Hive/Spark con el dashboard del PR #6

Ejecución nueva: 1 de diciembre de 2026. Este informe complementa los resultados
históricos; no sustituye ni reescribe sus fallos o limitaciones.

## Git y alcance

- Repositorio: `habycr/smartcity-analytics-bases`.
- Worktree: `/home/javier/Documentos/GitHub/smartcity-hadoop-dashboard-compat`.
- Rama: `feature/sprint2-hadoop-dashboard-compat`.
- Base: `98413d6d2de80a35de7e441f6bd60b67a30bda9b` (PR #6 integrado).
- Fabio incorporado en la base: `9c31fb6c04903104cc524f15fd011d3cfeb4b211`.
- La rama de compatibilidad preexistía, limpia, en `6f7eb6d`, sin commits propios.
  Se adelantó con `git rebase origin/development`; no hubo conflictos ni cambios
  que descartar. No se fusionó otra rama durante esta solicitud.
- El worktree principal `development`, el de defensa Sprint 1 y el worktree de
  integración de la solicitud anterior se conservaron. Este último conserva su
  merge local anterior, autorizado por aquella solicitud; no se reutilizó aquí.
- Cambios limitados a `hadoop/` y `docs/hadoop/`. No se cambió código de Spark,
  PostgreSQL, MongoDB ni ningún archivo de Fabio. No hubo push, PR, merge hacia
  development, acceso a Azure, migraciones compartidas ni limpieza de volúmenes.

El commit final y los hashes de protección se registran fuera del repositorio
para evitar la autorreferencia de escribir el SHA dentro de su propio commit.

## Auditoría y decisiones

| Hallazgo | Causa y consecuencia | Corrección / aceptación |
|---|---|---|
| SQL original no aceptado por `_query()` | `hivevar`, sin paginación PyHive; el dashboard lo rechaza | Cinco SQL en `hadoop/hive/dashboard/`; validador original intacto |
| Conexión PyHive cerrada antes del SQL | El transporte original es `TBufferedTransport` sin SASL; HS2 `NONE` esperaba negociación SASL | HS2 `NOSASL`; JDBC/Beeline con `;auth=noSasl`; probar ambas rutas reales |
| Delimitador SQL final rechazado | Hive 4 vía Thrift devolvió `ParseException` con `;` final | SQL de dashboard sin delimitador final; CLI conserva sus sentencias originales |
| H02 ignoraba desplazamiento con límite anidado | `LIMIT 1` dentro del CTE más paginación externa devolvía ganador para offsets 1/2/10000 | CTE de conteos + `ROW_NUMBER()` y `WHERE posicion=1`, luego paginación |
| Expansión adicional de literales | PyHive escapa comillas, pero `${...}` tiene significado independiente para Hive | `hive.variable.substitute=false` por defecto; probar literales contra el servidor. CLI habilita sustitución solo en su propia sesión |
| Temporales Docker persistentes | `subir`/`descargar` carecían de `finally` | Archivo UUID propio, limpieza exacta, SHA-256; errores y archivos ajenos conservados |
| OOM durante pruebas simultáneas | Servidor y dos clientes Beeline compartían límite de 1200 MiB; Docker registró OOM y reinició HS2 | Límite HS2 de 1600 MiB, heap servidor 640 y cliente 256; matriz final secuencial. No es una prueba de carga concurrente |
| Dependencias incompatibles en un solo venv | Hadoop fija Arrow 20/PyMongo 4.19; Fabio Arrow 22/PyMongo 4.15.5 | Dos entornos; sin modificar requisitos originales ni instalaciones globales |
| Spark bajo demanda recibe rutas locales | El adaptador protegido usa `Path.absolute()`/`exists()`, no URI HDFS | Lectura HDFS directa comprobada con `hadoop.probar_spark`; no se promete que el formulario acepte URI HDFS |
| PostgreSQL del sistema no accesible como Javier | El rol local `javier` no existe | Pruebas en PostgreSQL privado; no se cambió el servidor compartido |

Se inspeccionaron contratos/entrada, seis algoritmos de Javier, publicaciones,
S05/S10, CLI compartido, adaptadores, despachador, UI, carga/ingesta Hadoop,
configuración y pruebas. Las regresiones no demostraron necesidad de modificar
los algoritmos de Javier. Los archivos compartidos de Fabio permanecen intactos.

## Arquitectura y dos contratos SQL

Se conservan cinco contenedores del proyecto `smartcity_hadoop_s2`: NameNode,
dos DataNodes con volúmenes y UUID distintos, Metastore Derby persistente y
HiveServer2. Todos usan la imagen existente Hadoop 3.3.6/Hive 4.0.1/Java 8;
no se reconstruyó ninguna imagen. Compose monta únicamente el `hive-site.xml`
versionado sobre la configuración de HS2. Las dos recreaciones necesarias de
HS2 aplicaron transporte/configuración y después memoria; no borraron datos.

`hadoop/hive/consultas/H01.sql`–`H05.sql` conservan el contrato original:
variables `hivevar`, filtros fecha/zona/naturaleza, resultados completos y CLI.
`Cluster.hive()` usa Beeline NOSASL y activa sustitución en esa sesión. Los SQL
expandidos de `python -m hadoop.hive ... --solo-sql` siguen sirviendo en DBeaver.

`hadoop/hive/dashboard/H01.sql`–`H05.sql` satisfacen el contrato protegido:
SELECT/CTE único, parámetros `%(nombre)s` fuera de literales, ORDER BY completo,
`LIMIT %(offset)s, %(limit)s`, base elegida por conexión y tablas sin calificar.
Mantener ambos conjuntos evita mezclar los límites de navegación del dashboard
con la salida completa del CLI. La equivalencia se prueba sobre toda la salida
agregada, además de páginas y filtros, contra CLI y un control Arrow/Decimal
independiente por lotes. La duplicación se limita a cinco consultas pequeñas.

### Entrada, filtros y salida

Entrada real: tablas externas `lecturas`/`eventos` de cada snapshot completado,
almacenadas como Parquet en `/smartcity/curated/{mediciones,eventos}/<snapshot>`.
Se conservan `lectura_id`, `sensor_id`, `zona_id`, `tipo_sensor`, `variable`,
`valor DECIMAL(18,6)`, `unidad`, `fecha_utc TIMESTAMP`, `fuente`, `sintetico` y
coordenadas opcionales. Eventos conservan su identificador, categoría, severidad
y referencia opcional a lectura. No se deduplica ni se corrige la entrada al
consultar: cada fila cuenta; la carga valida IDs, nulos y duplicados antes.
El contrato de intercambio Hadoop sigue siendo **propuesta pendiente de
ratificación con Edward y Dylan**, no un acuerdo nuevo atribuido al equipo.

| Filtro Fabio | Semántica física |
|---|---|
| `desde`, `hasta` | `fecha_utc >= desde AND fecha_utc < hasta`; sesión y límites UTC |
| `zona` | `zona_id`, igualdad exacta |
| `tipo` | `tipo_sensor`, solo lecturas |
| `variable` | Igualdad exacta, solo lecturas; H03 además exige `temperatura` |
| `fuente` | Igualdad exacta antes de agregar |
| `naturaleza=real` | `sintetico=false` |
| `naturaleza=sintetico` | `sintetico=true` |
| `naturaleza=desconocido` | `sintetico IS NULL`, nunca interpretado como real |
| Filtro ausente (`None`) | No restringe esa dimensión |

El curated vigente rechaza `sintetico` nulo; por eso `desconocido` da vacío en
estos snapshots. H04 no declara `tipo`/`variable`: el despachador original los
informa como no aplicables. No hay filtros sobre columnas inexistentes.

| SQL | Columnas de salida / orden |
|---|---|
| H01 | `sensor_id, fuente, sintetico, cantidad_mediciones`; cantidad DESC y claves ASC |
| H02 | `sensor_id, cantidad_mediciones, cantidad_fuentes, cantidad_sinteticas, cantidad_observadas`; un ganador global, empate por sensor_id ASC |
| H03 | `unidad, fuente, sintetico, cantidad_mediciones, temperatura_promedio`; claves ASC, AVG decimal, sin mezclar °C/°F |
| H04 | `zona_id, fuente, sintetico, cantidad_eventos`; cantidad DESC y claves ASC; tabla eventos |
| H05 | `sensor_id, periodo_utc, fuente, sintetico, cantidad_mediciones`; día ASC y claves ASC; sin rellenar días |

PyHive devuelve H03 como `Decimal`; conserva H05 como fecha ISO de día UTC.
No se convierten promedios a float. Los IDs siguen siendo texto. H02 aplica la
página **después** de seleccionar el ganador: offset > 0 devuelve cero filas.
El adaptador permite límite 1–1000 y offset 0–10000; el despachador limita las
páginas a 250. H05 EPA tiene más grupos que esa ventana navegable: el control SQL
completo usa Thrift con tope 30000 agregados, sin alterar esos límites de Fabio.
No se promete navegar todos los grupos desde su UI.

PyHive 0.7.0 escapa valores a literales; no usa prepared statements del servidor.
Se probaron comillas, barras, comentarios SQL, punto y coma, Unicode, porcentaje,
saltos, tabuladores y `${hiveconf:...}`/`${env:...}`. La aceptación compara el
literal recibido por Hive y la salida filtrada, además del validador estático.

## Transferencias y memoria

`Cluster` usa `try/finally` para borrar solo `/data/transfer/<uuid>` o
`/data/descarga/<uuid>`. No hay glob, borrado recursivo remoto, limpieza antigua
ni eliminación de HDFS/volúmenes. Un fallo de limpieza conserva la excepción
original con una nota adicional; si la operación terminó, el fallo de limpieza
se propaga. La carga puede existir ya en HDFS: no se debe reintentar sobrescribir.

Las transferencias Docker admiten archivos regulares; un origen HDFS de tipo
directorio se rechaza antes de crear el temporal. La copia Docker se compara
por SHA-256. La descarga usa carpeta local privada,
verifica hash y publica con enlace exclusivo: ni un archivo preexistente, ni
un enlace roto, ni una carrera pueden sobrescribir el destino. Las pruebas
inyectan cp parcial, fallo HDFS, hash incorrecto y fallo de limpieza; la prueba
real verifica ida/vuelta y errores de rutas, conservando los temporales antiguos.

1600 MiB es el límite del contenedor HS2, no su heap ni consumo constante.
Los clientes CLI se ejecutan dentro de él. Ejecutar las suites Hive de forma
secuencial; esta validación no acredita concurrencia de usuarios arbitraria.
HDFS distribuye almacenamiento con dos réplicas; Hive MR y Spark `local[2]`
ejecutan cómputo local. No hay YARN, clúster Spark, HA del NameNode ni dos hosts
físicos independientes.

## Reproducción Ubuntu

No instalar sobre `.venv` del Sprint 1. Python usado: 3.12.3; Spark 4.0.1;
Java Spark privado: Temurin 17.0.21.1+2. El JRE de contenedores no cambia.

```bash
cd /home/javier/Documentos/GitHub/smartcity-hadoop-dashboard-compat
python3 -m venv /tmp/smartcity-compat-venv-20261201
/tmp/smartcity-compat-venv-20261201/bin/python -m pip install -r hadoop/requirements-spark.txt
python3 -m venv /tmp/smartcity-fabio-venv-20261201
/tmp/smartcity-fabio-venv-20261201/bin/python -m pip install -r hadoop/requirements-dashboard-pruebas.txt
export PYTHONDONTWRITEBYTECODE=1
export JAVA_HOME=/tmp/smartcity-compat-java17-20261201/jdk-17.0.21.1+2-jre
export SPARK_LOCAL_IP=127.0.0.1
```

Si el JRE privado no existe, obtenerlo y verificarlo sin cambiar Java global:

```bash
mkdir -p /tmp/smartcity-compat-java17-20261201
curl -fL --retry 2 -o /tmp/smartcity-compat-java17-20261201/jre.tar.gz \
 'https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.21.1%2B2/OpenJDK17U-jre_x64_linux_hotspot_17.0.21.1_2.tar.gz'
sha256sum /tmp/smartcity-compat-java17-20261201/jre.tar.gz
# Exigir: 5a092a0bc21de4c3d855480edd7945be9cfe157b38cdb84dac280511893bb009
# Solo después de verificar:
tar -xzf /tmp/smartcity-compat-java17-20261201/jre.tar.gz -C /tmp/smartcity-compat-java17-20261201
```

Para aplicar configuración a la instancia ya existente, primero `sg docker -c
'docker ps'`; después recrear solamente HS2, sin build ni cambios de volúmenes:

```bash
sg docker -c 'docker compose -p smartcity_hadoop_s2 -f /home/javier/Documentos/GitHub/smartcity-hadoop-dashboard-compat/hadoop/compose.yaml up -d --no-build --no-deps hiveserver2'
export SMARTCITY_EVIDENCIA=/tmp/smartcity-compat-evidencias-repeticion
mkdir -p "$SMARTCITY_EVIDENCIA"
sg docker -c '/tmp/smartcity-compat-venv-20261201/bin/python -m hadoop.cluster verificar'
```

Los siguientes paths apuntan a los snapshots **existentes**, sin regenerarlos:

```bash
export COMPAT_DATOS=/home/javier/Documentos/SmartCity_Evidencias_Sprint2_Hadoop/ejecucion_20261201T063110Z/datos
/tmp/smartcity-compat-venv-20261201/bin/python -m unittest discover -s hadoop/pruebas -p 'test_*.py' -v
PYSPARK_PYTHON=/tmp/smartcity-fabio-venv-20261201/bin/python /tmp/smartcity-fabio-venv-20261201/bin/python -m unittest discover -s spark/pruebas -p 'test_*.py' -v
/tmp/smartcity-fabio-venv-20261201/bin/python -m unittest discover -s tests/integracion -p 'test_*.py' -v
SMARTCITY_TEST_POSTGRES=1 /tmp/smartcity-fabio-venv-20261201/bin/python -m unittest discover -s app/tests -p 'test_*.py' -v
sg docker -c '/tmp/smartcity-compat-venv-20261201/bin/python -m hadoop.pruebas.integracion --snapshot "$COMPAT_DATOS/fixture_hadoop_v1"'
# Esperar a que termine completamente antes de la siguiente suite Hive.
sg docker -c '/tmp/smartcity-fabio-venv-20261201/bin/python -m hadoop.pruebas.dashboard_hive --fixture "$COMPAT_DATOS/fixture_hadoop_v1" --epa "$COMPAT_DATOS/epa_integracion_20261201" --salida "$SMARTCITY_EVIDENCIA/hive-dashboard"'
PYSPARK_PYTHON=/tmp/smartcity-compat-venv-20261201/bin/python /tmp/smartcity-compat-venv-20261201/bin/python -m hadoop.probar_spark --snapshot "$COMPAT_DATOS/epa_integracion_20261201" --con-s03 --salida "$SMARTCITY_EVIDENCIA/spark-hdfs.json"
```

Cada salida nueva exige no existir; para repetir usar otro directorio/archivo.
La prueba PostgreSQL original usa un clúster efímero propio, socket privado,
puerto 55439 y roles separados, nunca Azure. Su caso mensual exige que exista
`spark/salidas/dashboard-demo/aprobados.json`; sin él se registra SKIP, no PASS.
En esta ejecución se probó en el worktree temporal intacto de Fabio con un enlace
ignorado hacia las publicaciones externas, y luego aprobó los diez casos.
No colocar datasets de ejecución dentro de Git.

### Dashboard original, conexiones y demostración

```bash
export SMARTCITY_MODE=conectado
export SMARTCITY_TIMEOUT=60
export SMARTCITY_HIVE_HOST=127.0.0.1
export SMARTCITY_HIVE_PORT=10000
export SMARTCITY_HIVE_DB=smartcity_epa_integracion_20261201
export SMARTCITY_HIVE_QUERIES=/home/javier/Documentos/GitHub/smartcity-hadoop-dashboard-compat/hadoop/hive/dashboard
export SMARTCITY_MONGO_URI=mongodb://127.0.0.1:27017
export SMARTCITY_MONGO_DB=smartcity_integracion
# Configurar un DSN LOCAL con rol SELECT explícito; no copiar un DSN de Azure.
export SMARTCITY_PG_DSN='host=/tmp/smartcity-compat-evidencias-20261201/postgres-aislado port=55442 user=dashboard_lector dbname=postgres'
export SMARTCITY_SPARK_RUNS=/tmp/smartcity-compat-evidencias-20261201/spark-demo
export SMARTCITY_SPARK_APPROVED="$SMARTCITY_SPARK_RUNS/aprobados.json"
export SMARTCITY_SPARK_DEMO_RUNS="$SMARTCITY_SPARK_RUNS"
export SMARTCITY_SPARK_DEMO_APPROVED="$SMARTCITY_SPARK_APPROVED"
export SMARTCITY_SPARK_PYTHON=/tmp/smartcity-fabio-venv-20261201/bin/python
export SMARTCITY_SPARK_TIMEOUT=240
/tmp/smartcity-fabio-venv-20261201/bin/python -m streamlit run app/streamlit_app.py --server.address 127.0.0.1 --server.port 8501 --server.headless true --browser.gatherUsageStats false
```

Para generar publicaciones DEMO genuinas en un directorio externo **nuevo**:

```bash
/tmp/smartcity-fabio-venv-20261201/bin/python -m app.prepare_spark_demo --salida "$SMARTCITY_EVIDENCIA/spark-demo"
# Ajustar SMARTCITY_SPARK_* a esa nueva raíz antes de iniciar Streamlit.
/tmp/smartcity-fabio-venv-20261201/bin/python -m hadoop.pruebas.spark_dashboard --publicaciones "$SMARTCITY_EVIDENCIA/spark-demo" --salida "$SMARTCITY_EVIDENCIA/spark-dashboard.json"
/tmp/smartcity-fabio-venv-20261201/bin/python -m hadoop.pruebas.mongo_dashboard --salida "$SMARTCITY_EVIDENCIA/mongo-dashboard.json"
/tmp/smartcity-fabio-venv-20261201/bin/python -m hadoop.pruebas.postgres_dashboard --salida "$SMARTCITY_EVIDENCIA/postgres-dashboard.json"
/tmp/smartcity-fabio-venv-20261201/bin/python -m hadoop.pruebas.dashboard_ui --publicaciones "$SMARTCITY_EVIDENCIA/spark-demo" --salida "$SMARTCITY_EVIDENCIA/streamlit"
```

La instancia PostgreSQL privada de esta ejecución se reproduce con el script
externo `preparar-postgres-aislado.py`, que deja `01_schema`, `02_seed`, vistas,
materializada y esquema Spark en una carpeta/socket propios; rechaza reutilizar
su carpeta. Cambiar sus rutas si ya existe; nunca apuntarlo a un servidor ajeno.
El contenido es DEMO, no las 500000 lecturas EPA ni el catálogo real compartido.
Los logs y configuración de ese fixture se conservan; su directorio de base
activo no se copia como si fuera un respaldo válido.

Demostración en el navegador:

1. `http://127.0.0.1:8501`: Conectado, Centro de consultas, motor Hadoop/Hive.
   Elegir H01–H05. Con naturaleza Real, H03 y eventos DEMO no dan filas; es una
   ejecución válida vacía. Para H04 seleccionar Simulado o Todas (separadas).
2. Reiniciar Streamlit con `SMARTCITY_HIVE_DB=smartcity_fixture_hadoop_v1` para
   demostrar H03; seleccionar Simulado. Promedios 15 °C y 59 °F, claramente
   sintéticos. Cambiar el entorno no cambia una aplicación ya arrancada.
3. MongoDB Q01: sensor `EPA-01-003-0010-88101-3`; Q02 requiere ambas fechas y
   Q09 también variable/unidad. Usar enero–diciembre 2025 para EPA.
4. PostgreSQL privado: datos `DEMO - generado por 02_seed.sql`. El catálogo,
   observaciones, vistas y funciones se prueban con su población, sin comparar
   sus números con Mongo/Hive EPA. Seleccionar Simulado para sus observaciones.
5. Spark: S05/S10 y seis consultas de Javier tienen publicaciones DEMO reales
   de Spark. En Conectado siguen siendo sintéticas, con naturaleza publicada
   visible; si cambian filtros se informa Histórico. No se etiquetan como EPA.
6. `http://127.0.0.1:8502`: instancia Demo preparada en esta ejecución. Navegar,
   aplicar/limpiar filtros, mapa, tablas, actualización y S05 bajo demanda.

Demo no necesita servicios conectados; Hive aparece pendiente allí por decisión
del dashboard original. Conectado no sustituye errores por Demo. La matriz
prueba base Hive ausente y puerto cerrado; ambos conservan estado Error.
La cobertura de temperatura EPA sigue ausente aunque H03 funcione con fixture.

DBeaver: URL
`jdbc:hive2://127.0.0.1:10000/smartcity_epa_integracion_20261201;auth=noSasl`,
usuario `hive`, contraseña vacía. Interfaces: HDFS `http://127.0.0.1:9870`,
HiveServer2 `http://127.0.0.1:10002`. Metastore permanece interno a Docker.
No se modificó el perfil de DBeaver ni la apariencia del dashboard.

## Resultados y evidencias de esta ejecución

### Archivos de la entrega

| Tipo | Archivos | Justificación |
|---|---|---|
| Modificados | `hadoop/cluster.py` | Transporte JDBC NOSASL, ámbito de hivevar, temporales seguros, SHA-256 y publicación exclusiva |
| Modificados | `hadoop/compose.yaml`, `hadoop/config/hive-site.xml` | Configuración HS2 sin build, NOSASL, literales sin expansión y memoria corregida |
| Modificado | `hadoop/probar_jdbc.py` | Comprobar el nuevo contrato JDBC con el cliente de DBeaver |
| Modificado | `hadoop/probar_spark.py` | IDs únicos, procedencia y S03 opcional sobre HDFS real |
| Modificado | `hadoop/referencia.py` | Control independiente para fuente/variable/tipo antes de agregar |
| Modificados | `hadoop/README.md`, `docs/hadoop/guia_dbeaver_hdfs.md` | Configuración, recursos y URLs vigentes, sin reescribir informes históricos |
| Creados | `hadoop/hive/dashboard/H01.sql`, `H02.sql`, `H03.sql`, `H04.sql`, `H05.sql` | Cinco contratos PyHive paginados; SQL originales intactos |
| Creados | `hadoop/pruebas/test_transferencias.py`, `test_dashboard_sql.py` | Regresiones de errores, integridad y validación protegida |
| Creado | `hadoop/pruebas/dashboard_hive.py` | Matriz de equivalencia, filtros, paginación y seguridad real |
| Creado | `hadoop/pruebas/dashboard_ui.py` | Streamlit original mediante AppTest y motores reales |
| Creados | `hadoop/pruebas/mongo_dashboard.py`, `postgres_dashboard.py`, `spark_dashboard.py` | Aceptación por adaptadores originales, sin reimplementarlos |
| Creado | `hadoop/requirements-dashboard-pruebas.txt` | Entorno de aceptación separado, incluidos PyHive y Playwright |
| Creado | `docs/hadoop/compatibilidad_dashboard_sprint2.md` | Informe nuevo, reproducción, hallazgos, resultados y pendientes |

Son 22 archivos: 14 creados y 8 modificados. No se modificó ningún algoritmo
Spark de Javier ni los archivos protegidos compartidos de Fabio.

### Estado individual Spark

| Consulta | Estado comprobado |
|---|---|
| S01 | Implementada; regresión, publicación y 500000 lecturas HDFS/63 sensores |
| S02 | Pendiente de Edward; no se creó implementación ficticia |
| S03 | Implementada; regresión, publicación y 21169 grupos diarios HDFS |
| S04 | Implementada; regresión, publicación y lector del dashboard |
| S05 | Fabio intacto; regresión, publicación, lector y cálculo real bajo demanda en Chrome |
| S06 | Implementada; regresión, publicación y lector del dashboard |
| S07 | Implementada; regresión, publicación y lector del dashboard |
| S08 | Pendiente de Edward; no se creó implementación ficticia |
| S09 | Implementada; regresión, publicación mensual y publicador PostgreSQL |
| S10 | Fabio intacto; consolidado de nueve estados, con S02/S08 pendientes; publicación y dashboard |

### Hive: resultados esperados y observados

Todas las filas siguientes aprobaron CLI Beeline, SQL completo mediante Thrift,
adaptador original, despachador original, filtros y paginación. Las tablas son
HDFS reales. H02 offset > 0 devuelve vacío; H03 conserva Decimal; H05 conserva
el día UTC. Los valores observados coincidieron con los controles independientes.

| Consulta | Fixture sintético: esperado = obtenido | Snapshot EPA: esperado = obtenido | Estado |
|---|---|---|---|
| H01 | 5 grupos, 12 lecturas | 63 grupos, 500000 lecturas | PASS |
| H02 | DEMO-SA, 3 lecturas; empate resuelto | EPA-01-073-1010-88101-3, 8746 lecturas | PASS |
| H03 | 15.0000000000 °C y 59.0000000000 °F | 0 filas; sin temperatura canónica | PASS, vacío válido EPA |
| H04 | 2 zonas, 3 eventos sintéticos | 7 zonas, 10 eventos DEMO | PASS |
| H05 | 9 grupos diarios | 21169 grupos diarios, 500000 lecturas | PASS |

La matriz final tiene 208 casos: incluye cuatro rechazos locales de paginación
inválida y dos errores de conexión controlados, además de consultas reales.
No hubo mocks de conexiones en esa matriz.

### Historial conservado de fallos y correcciones

- `dependencias.log`: instalación conjunta rechazada por pins incompatibles;
  resuelto mediante entornos separados, sin tocar requisitos de Fabio.
- `hive-preliminar.log`: EOF por transporte SASL/NOSASL incompatible;
  `hive-preliminar-nos-asl.log`: delimitador final rechazado por Hive 4.
- `hadoop-unitarias-final.log`: cinco subpruebas de una aserción nueva confundían
  un punto y coma del comentario con el delimitador. Corregidas, log conservado.
- `mongo-dashboard.json`: Q09 falló por keyword duplicada del arnés nuevo;
  corregido antes de las 17 comprobaciones finales.
- `hive-dashboard/`: tres fallos iniciales de H02 por LIMIT anidado, seguidos de
  fallos de transporte al reiniciarse HS2 por OOM durante suites concurrentes.
- `hive-H02-final/`: ensayo incompleto por colisión de nombres del arnés nuevo;
  corregida. `hive-H02-corregido/` y `hive-dashboard-final/` son intentos previos
  incompletos, no acreditan aceptación final.
- `docker-oom-eventos.jsonl`: un evento OOM antes del ajuste de memoria. El
  ensayo secuencial definitivo está en `hive-dashboard-aceptacion/`.
- `visual-demo.log`: intento anterior a finalizar la instalación de Playwright.
  El recorrido original completo aprobó en `visual-demo-final.log`.
- `visual-conectado*.log`: intentos de arnés con resultados transitorios o menú
  lateral fuera del área útil. La ejecución final espera la retirada del
  resultado anterior, reruns completos y desplaza el formulario; se guardaron
  DOM/capturas fallidas y `visual-conectado-verificado/` contiene H01–H05 reales.

Los intentos interrumpidos no se convierten en PASS. Las tablas de cierre usan
los ensayos definitivos indicados, manteniendo todos los archivos anteriores.


### Cierre de pruebas e infraestructura

Resultados de los ensayos definitivos, con código de salida comprobado:

| Suite | PASS | FAIL | SKIP | BLOCKED |
|---|---:|---:|---:|---:|
| Hadoop | 44 | 0 | 0 | 0 |
| Hive | 208 | 0 | 0 | 0 |
| Spark | 142 | 0 | 0 | 0 |
| Dashboard | 22 | 0 | 0 | 0 |
| PostgreSQL | 10 | 0 | 0 | 0 |
| Integración real | 140 | 0 | 0 | 1 |

La fila Integración real reúne 31 casos HDFS/Hive (incluidos seis comandos,
caída/recuperación de un DataNode y reinicio persistente), 4 transferencias,
2 ejecuciones Spark/HDFS, 17 casos MongoDB, 19 PostgreSQL/adaptador, 20 lector
Spark, 30 AppTest, 1 recorrido Chrome Demo original, 5 consultas Chrome Conectado,
1 JDBC con DBeaver y 10 invocaciones del CLI público de Hadoop. No son mocks de
servicio. Los 22 casos Dashboard de su suite original sí incluyen pruebas
unitarias con mocks; no se usan para acreditar conectividad real.

BLOCKED=1 corresponde al servidor PostgreSQL compartido local sin rol `javier`.
No es una falla de la base aislada: Q01–Q10/C01–C05, vistas, funciones y el
publicador transaccional aprobaron allí. Se conservan los SKIP iniciales de las
pruebas PostgreSQL desactivadas/sin publicación mensual; el ensayo definitivo
usó activación explícita y S09 genuino, con diez PASS y ningún SKIP.

La captura final confirma cinco contenedores activos, dos DataNodes con UUID
distintos, 29 bloques con dos réplicas en nodos distintos, FSCK HEALTHY y cero
bloques perdidos/corruptos. HDFS conserva 16 archivos, 249346037 bytes lógicos y
498692074 bytes con replicación, iguales al volumen de datos anterior; creció
solo el número de directorios de pruebas. Manifiestos completados: fixture
12 lecturas/3 eventos, EPA 500000/10 eventos. No hubo nuevos eventos Docker OOM
después del ajuste. NameNode, HS2 y ambas instancias Streamlit devolvieron HTTP
200. Los tamaños aparentes de cada volumen y memoria observada están en
`infraestructura-final/`; son mediciones puntuales, no máximos de consumo.

Las 35 rutas del PR #6 se comprobaron con SHA-256 contra
`98413d6d2de80a35de7e441f6bd60b67a30bda9b`, además de verificar el resto de
`app/`, `tests/integracion/` y prefijos protegidos. Comando ejecutado:

```bash
python3 /tmp/smartcity-compat-evidencias-20261201/auditar-git.py
# PASS: 35 archivos PR #6 intactos; cambios limitados a Hadoop y docs/hadoop;
# diff --check limpio
```

La misma comprobación se repite después del commit y guarda el SHA final en
`auditoria-git.json`. No cambió `app/`, S05/S10, adaptadores, pruebas, PDFs,
documentación de Fabio ni sus modificaciones de CLI/exportación/publicación.
La revisión de secretos no encontró credenciales en los 22 archivos entregados.

Evidencias originales de esta sesión:
`/tmp/smartcity-compat-evidencias-20261201`. Se conserva una copia duradera en
`~/Documentos/SmartCity_Evidencias_Compat_Sprint2/ejecucion_20261201_*`, con
`RESUMEN_FINAL.json`, `RESUMEN_PRUEBAS.json`, índices SHA-256, capturas, scripts,
logs actuales y fallidos. No incluye el directorio activo de PostgreSQL como
respaldo, ni datasets masivos, ni los entornos virtuales/JRE temporales.

**Estado: listo para revisión técnica y gráfica.** Los bloqueos de población,
PostgreSQL compartido y alcance de la rúbrica están explícitos; este cierre no
acredita el Sprint 2 completo ni publica la rama.

## Pendientes y límites por responsable

- **Edward:** S02/S08, segunda fuente real independiente, temperatura real y
  eventos observados con trazabilidad; ratificación del ETL/manifiesto común.
  Las 500000 lecturas de EPA conservan la procedencia registrada; esta tarea no
  reaudita los ZIP originales ni acredita el ensayo final de un millón.
- **Dylan:** ratificar el contrato de intercambio y reproducir NOSASL/JDBC y los
  límites de memoria en su equipo. Dos DataNodes sobre un host no prueban
  tolerancia a la pérdida de dos discos/hosts físicos.
- **Javier:** repetir el benchmark final y validación comparativa sobre la
  población acordada cuando Edward la entregue. Las pruebas locales de Spark
  no son un clúster distribuido ni una comparación controlada de rendimiento.
- **Fabio/equipo:** revisión humana de las capturas y experiencia gráfica; los
  límites 10000/250 de navegación y la ruta local del cálculo bajo demanda son
  contratos protegidos. Si se necesita cambiarlos, requiere una tarea posterior
  autorizada sobre su código. Se observa contraste bajo en títulos/KPI del
  tema claro predeterminado; no se cambió CSS, tema, estructura ni diseño.
- **Equipo:** el PostgreSQL compartido real no se modificó ni se acredita con
  los números del fixture privado. Configurar su rol de lectura autorizado y
  comprobar esa población antes de comparaciones entre motores.

El estado esperado para entrega es **listo para revisión técnica y gráfica**,
sujeto a los resultados finales registrados. No equivale a Sprint 2 completo,
ni autoriza publicación, PR o merge.
