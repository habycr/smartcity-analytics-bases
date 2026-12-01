# Benchmarks J3 de Javier

Protocolo y límites: [protocolo.md](protocolo.md). Evidencia ejecutada:
[RESULTADOS_J3.md](RESULTADOS_J3.md). Mantener datos/salidas voluminosos en `/tmp`
o una ruta de trabajo ajena a Git. Solo resultados experimentales pequeños,
manifiesto y planes revisados se versionan en `resultados/`.

## Ubuntu, entorno aislado

Python 3.12 y Java 17, PySpark 4.0.1. No modificar el entorno del sprint 1.

```bash
python3 -m venv /tmp/smartcity-spark-venv
/tmp/smartcity-spark-venv/bin/python -m pip install -r benchmarks/requirements.txt
# Si Java no existe, instalar una distribución Java 17 en una ruta privada.
# Distribución usada en esta ejecución, sin sudo:
curl --fail --location --output /tmp/smartcity-jdk17.tar.gz \
 'https://api.adoptium.net/v3/binary/version/jdk-17.0.21%2B9/linux/x64/jdk/hotspot/normal/eclipse'
mkdir -p /tmp/smartcity-jdk17
tar -xzf /tmp/smartcity-jdk17.tar.gz -C /tmp/smartcity-jdk17 --strip-components=1
export JAVA_HOME=/tmp/smartcity-jdk17
export PYSPARK_PYTHON=/tmp/smartcity-spark-venv/bin/python
export SPARK_LOCAL_IP=127.0.0.1
export PATH="/tmp/smartcity-spark-venv/bin:$PATH"
```

SHA-256 del archivo Java usado:
`8b9b611d917e3dfd8419d3566b5949226f69b052fed7e109c1368add1dfe8711`.
Cada descarga/entorno requiere espacio para PySpark y sus JAR. No se necesita
pandas, HDFS, PostgreSQL ni instalar herramientas globales.

## Experimento con colección existente, solo lectura

Asignar `MONGO_URI` de manera privada si hay credenciales. La URI local de este
ejemplo no tiene autenticación. No guardar URIs privadas ni `.env` en Git.
Los directorios deben ser NUEVOS; si se repite, cambiar todos los sufijos.

```bash
export MONGO_URI=mongodb://127.0.0.1:27017
export SMARTCITY_BENCH_DB=smartcity_demo_1M
export SMARTCITY_BENCH_COLLECTION=lecturas
python -m benchmarks.snapshot --salida /tmp/j3-snapshot-demo \
 --snapshot-id demo1m-defensa
python -m benchmarks.ejecutar_spark --snapshot /tmp/j3-snapshot-demo/snapshot.json \
 --salida /tmp/j3-spark-demo --repeticiones 3
python -m benchmarks.ejecutar_mongo --snapshot /tmp/j3-snapshot-demo/snapshot.json \
 --salida /tmp/j3-mongo-demo --repeticiones 3
python -m benchmarks.comparar /tmp/j3-spark-demo/registros.json \
 /tmp/j3-mongo-demo/registros.json --salida /tmp/j3-comparacion-demo.json
```

`--caso sensores|diaria|ambos`; `--filtros` recibe un objeto JSON, por ejemplo:
`--filtros '{"desde":"2025-01-01T00:00:00Z","hasta":"2025-02-01T00:00:00Z","sintetico":false}'`.
La colección debe existir y cumplir el contrato. Servicio/contrato/snapshot
inválido devuelve código 2 y no acredita experimento. Los archivos parciales
sin `registros.json` final no son evidencia de una ejecución completa.

## Pruebas pequeñas

```bash
# Spark y contrato; Mongo real se omite explícitamente si falta la variable.
python -m unittest discover -s benchmarks/pruebas -p 'test_*.py' -v
# Autoriza únicamente colecciones NUEVAS del propio test en esta base aislada:
SMARTCITY_BENCH_TEST_DB=smartcity_bench_test_defensa \
 python -m unittest discover -s benchmarks/pruebas -p 'test_*.py' -v
```

El prefijo de base `smartcity_bench_test_` es obligatorio para esas pruebas.
Solo se elimina la colección de nombre aleatorio creada por el propio test;
nunca se hace dropDatabase, se crean índices ni se alteran datos reales.
Si se habilitan pruebas Mongo y el servicio falla, fallan las pruebas; no se
simula una conexión. Sin habilitarlas, el SKIP no es PASS de integración Mongo.

Para una entrada curated futura de Edward, validar primero su contrato y
manifestar el snapshot; no renombrar un archivo arbitrario para hacerlo pasar
por una extracción Mongo comparable. El runner actual requiere el manifiesto
experimental documentado. Publicación J4 acepta curated JSONL/Parquet sin Mongo.
