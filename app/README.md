# SmartCity Analytics · Dashboard

Aplicación Streamlit para explorar indicadores urbanos y consultar PostgreSQL, MongoDB, Hadoop mediante Hive y resultados publicados por Apache Spark. El modo **Demo** usa un escenario sintético determinista. El modo **Conectado** presenta el estado de cada integración y utiliza los servicios y publicaciones configurados.

## Inicio desde la raíz

Usa el entorno `.venv-dashboard` existente o créalo con un intérprete Python 3.13. Instala las dependencias de la aplicación en ese entorno y arranca el servidor en la interfaz local.

```bash
python3.13 -m venv .venv-dashboard
.venv-dashboard/bin/python -m pip install -r app/requirements.txt
SMARTCITY_MODE=demo .venv-dashboard/bin/python -m streamlit run app/streamlit_app.py --server.address 127.0.0.1
```

Abre `http://127.0.0.1:8501`. Puedes aplicar los filtros del escenario desde el panel lateral. Para cargar también el gráfico y las consultas genuinas de Spark en Demo, prepara primero las publicaciones en un entorno separado con Java 17 o 21 y PySpark 4.0.1. La primera ejecución genera los archivos locales de demostración y su puntero de aprobación. [Versiones de Apache Spark 4.0.1](https://spark.apache.org/docs/4.0.1/)

```bash
python3.13 -m venv .venv-spark
.venv-spark/bin/python -m pip install -r spark/requirements.txt
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$PWD/.venv-spark/bin/python"
.venv-spark/bin/python -m app.prepare_spark_demo
```

La JVM usa `java` de `PATH` o el JDK indicado mediante `JAVA_HOME`. Consulta la configuración probada por el equipo cuando debas preparar Java y Spark desde cero. [Guía Spark](../spark/README.md)

## Conectar servicios

Selecciona `SMARTCITY_MODE=conectado` al arrancar y configura en la sesión las variables aplicables. Usa credenciales de lectura autorizadas provistas por tu entorno local. Guarda las publicaciones analíticas en rutas con permisos adecuados para el proceso Streamlit.

El archivo [dashboard.env.example](dashboard.env.example) muestra las variables y sus valores iniciales.

| Variable | Uso |
|---|---|
| `SMARTCITY_MODE` | `demo` por defecto o `conectado`. |
| `SMARTCITY_TIMEOUT` | Tiempo de espera por operación. Predeterminado 8 segundos, rango de 1 a 60. |
| `SMARTCITY_PG_DSN` | DSN del rol de lectura PostgreSQL. |
| `SMARTCITY_MONGO_URI` | URI del rol de lectura MongoDB. |
| `SMARTCITY_MONGO_DB` | Base MongoDB, `smartcity_analytics` por defecto. |
| `SMARTCITY_HIVE_HOST`, `SMARTCITY_HIVE_PORT`, `SMARTCITY_HIVE_DB` | HiveServer2 binario NOSASL del entorno local controlado. Puerto `10000` y base `default` por defecto. |
| `SMARTCITY_HIVE_QUERIES` | Directorio con `H01.sql` a `H05.sql` revisados por el equipo Hadoop. Dependencias opcionales en `app/requirements-hive.txt`. |
| `SMARTCITY_SPARK_RUNS`, `SMARTCITY_SPARK_APPROVED` | Raíz de publicaciones y ruta al JSON de ejecuciones aprobadas. El JSON asigna cada ID a un `run_id`, por ejemplo `{"S05":"ranking-20261130"}`. |
| `SMARTCITY_SPARK_DEMO_RUNS`, `SMARTCITY_SPARK_DEMO_APPROVED` | Rutas alternativas para resultados sintéticos genuinos. Los valores por defecto corresponden a `spark/salidas/dashboard-demo` y su `aprobados.json`. |
| `SMARTCITY_SPARK_PYTHON` | Intérprete del entorno Spark. Por defecto, `.venv-spark/bin/python`. |
| `SMARTCITY_SPARK_INPUT`, `SMARTCITY_SPARK_INPUT_FORMAT`, `SMARTCITY_SPARK_SNAPSHOT` | Ruta local de curated, formato `parquet` o `jsonl` y un ID de snapshot para calcular bajo demanda en Conectado. |
| `SMARTCITY_SPARK_TIMEOUT` | Límite del cálculo local en segundos. Predeterminado 120, rango de 15 a 600. |

La comprobación de estado de Hive requiere el contrato SQL y el servicio del equipo. El dashboard consulta publicaciones Spark por `run_id`. Cuando el intérprete y la entrada están disponibles, el centro de consultas puede recalcular S01, S03 a S07 y S09 bajo demanda. El cálculo usa un directorio temporal. Exporta y aprueba un nuevo resultado por CLI para conservarlo o incluirlo en S10. [Contrato y pasos de publicación](../docs/dashboard.md)

## Pruebas

```bash
.venv-dashboard/bin/python -B -m unittest discover -s tests/integracion -p 'test_*.py' -v
SMARTCITY_TEST_POSTGRES=1 .venv-dashboard/bin/python -B -m unittest discover -s app/tests -p 'test_*.py' -v
.venv-spark/bin/python -B -m unittest discover -s spark/pruebas -p 'test_*.py' -v
```

La suite PostgreSQL crea su propio clúster temporal con socket Unix y TCP deshabilitado. Requiere `pg_config` y los binarios de servidor PostgreSQL en el entorno local. La prueba del publicador que consume un Parquet genuino requiere ejecutar primero `app.prepare_spark_demo`.

Con los dos ZIP EPA en `datos/reales`, se puede repetir la verificación Spark de una muestra con este comando y un directorio de salida nuevo.

```bash
SPARK_LOCAL_IP=127.0.0.1 .venv-spark/bin/python -B -m tests.integracion.validar_epa_spark \
  --salida /tmp/smartcity-dashboard-epa-prueba
```

La revisión visual se realiza en el servidor local, abriendo las vistas, aplicando filtros, ejecutando consultas y verificando cambios en tarjetas, gráficos y tablas. El escenario sintético permite repetir el recorrido con una entrada fija. [Guía de defensa y matriz de cobertura](../docs/dashboard.md)

Con Streamlit local en ejecución, las publicaciones demo preparadas y un navegador Chromium instalado, el recorrido también puede reproducirse con Playwright.

```bash
.venv-dashboard/bin/python -m pip install playwright==1.65.2
.venv-dashboard/bin/python -B tests/integracion/visual_dashboard.py --spark --live \
  --browser /ruta/al/ejecutable/chromium --output /tmp/smartcity-dashboard-visual
```
