# Guía de defensa de Javier — Spark, J3 y J4

Esta guía separa lo demostrado localmente de la integración pendiente. No es
evidencia de un ensayo oral cronometrado. Ensayar con el tiempo que asigne el
profesor y acordar transiciones con el equipo; no se atribuye una duración
oficial que no fue aportada.

## Arquitectura que puedo explicar

PostgreSQL organiza catálogos y mediciones relacionales con PK/FK y SQL;
MongoDB guarda documentos de lecturas/eventos y ejecuta agregaciones. HDFS
almacena archivos en bloques distribuidos/replicados; Hive o MapReduce debe
realizar procesamiento propio sobre ellos. Spark procesa DataFrames/SQL,
series, ventanas y joins y exporta resultados. HDFS es almacenamiento;
Spark es un motor de procesamiento. Ninguno acredita por sí solo todo el flujo.

Flujo esperado del equipo: fuentes → ingestión y catálogos PG/Mongo →
exportación/HDFS → curated de Edward → Spark → resultados con run_id →
adaptador/almacenamiento/dashboard de Fabio. Dylan despliega HDFS/Hive.
En esta ejecución se probó una ruta experimental Mongo→JSONL→Spark→Parquet/
JSONL→lector, **sin HDFS ni dashboard**. No presentar local[2] como dos nodos.

DataFrames y SQL expresan operaciones sobre el mismo motor/optimizador. La API
analítica recibe un DF tipado, independiente de lectura y terminal. Hay una
formulación SQL diaria que se contrasta con la API en pruebas. Las seis
funciones de consultas no se reescribieron para J3/J4.

## Las seis consultas

Preparación desde raíz:

```bash
export JAVA_HOME=/tmp/smartcity-jdk17
export PYSPARK_PYTHON=/tmp/smartcity-spark-venv/bin/python
export SPARK_LOCAL_IP=127.0.0.1
export PATH="/tmp/smartcity-spark-venv/bin:$PATH"
export MUESTRA=spark/datos_muestra/anual_anomalias_sinteticas.jsonl
```

El entorno se reproduce con [benchmarks/README.md](../benchmarks/README.md).
MUESTRA tiene 23 filas **artificiales**, con dos años inventados para verificar
métodos. No acredita dos fuentes reales ni años representativos.

| Consulta/pregunta | Método y operaciones | Fórmula / interpretación | Limitaciones |
|---|---|---|---|
| S01: ¿qué sensores generan más lecturas? | filtros, groupBy sensor, count, orderBy | n_s=COUNT(*) por sensor; muestra de 23: 11/6/6 | no bytes ni calidad; duplicados pesan y S01 no separa unidad global |
| S03: ¿cómo evoluciona una variable? | date_trunc UTC, groupBy siete claves, AVG/MIN/MAX/COUNT | media=sum(valor)/n, decimal(22,10) | conserva unidad/tipo/fuente/naturaleza; huecos sin filas y períodos filtrados parciales |
| S04: ¿se asocian dos variables en períodos comunes? | medias S03, catálogos, inner/full/left joins, ventanas, corr | r=sum((x-mediaX)(y-mediaY))/sqrt(sum(dx²)sum(dy²)); fixture r=1, seis pares | no causalidad; constantes/ausencias/insuficiencia → NULL con estado; no cruzar fuentes |
| S06: ¿qué tendencia y variación se observa? | medias S03, lag y ventana ordenada por serie | delta=m_t-m_prev; %=100*delta/m_prev; móvil=media no ponderada de k medias | exige períodos consecutivos; huecos/primera fila/ventana incompleta → NULL; base0 sin %; no modelo predictivo validado |
| S07: ¿qué lecturas son candidatas estadísticas? | ventanas por sensor/serie; media decimal, centrado, stddev_samp, clasificación | s=sqrt(sum((x-media)²)/(n-1)), Z=(x-media)/s; abs(Z)>=3 por defecto | línea base incluye candidata y duplicados; grupos constantes/insuficientes sin clasificación; un candidato de once en fixture |
| S09: ¿cómo difieren años en soporte coincidente? | agregación a celdas hora UTC, joins de mes/día/hora, medias y cobertura | media anual comparada=media de celdas comunes; delta y % con base distinta de0 | no compara promedios globales con cobertura distinta; febrero29 sin pareja se excluye; 2/4 y100% en fixture con solo3/744 horas |

Comandos completos para demostrar cada método:

```bash
python -m spark.cli --consulta S01 --entrada "$MUESTRA" --formato jsonl
python -m spark.cli --consulta S03 --entrada "$MUESTRA" --formato jsonl --granularidad dia
python -m spark.cli --consulta S04 --entrada "$MUESTRA" --formato jsonl --variable-x pm25 --variable-y pm10
python -m spark.cli --consulta S06 --entrada "$MUESTRA" --formato jsonl --ventana-periodos 3
python -m spark.cli --consulta S07 --entrada "$MUESTRA" --formato jsonl --umbral-z 3
python -m spark.cli --consulta S09 --entrada "$MUESTRA" --formato jsonl --anio-base 2025 --anio-comparacion 2026
```

`--limite` solo limita filas mostradas; no la población analizada. Los filtros
fechas `[desde,hasta)`, zona y naturaleza se documentan en
[analisis_spark.md](analisis_spark.md). S09 usa años, no rango arbitrario.

## Esquema, plan y Spark SQL

Este bloque muestra tipos y plan real y verifica SQL frente a DataFrames sobre
el fixture. El collect implícito de show está acotado; el cálculo es Spark.

```bash
python - <<'PY'
from pyspark.sql import SparkSession
from spark.entrada import leer_lecturas
from benchmarks.semantica import operacion_spark
from spark.consultas.S04 import correlacion_variables
from spark.consultas.S07 import detectar_anomalias

s = (SparkSession.builder.master("local[2]").appName("defensa-Javier")
     .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
d = leer_lecturas(s, "spark/datos_muestra/anual_anomalias_sinteticas.jsonl", "jsonl")
d.printSchema()
api = operacion_spark(d, "diaria", {})
sql = operacion_spark(d, "diaria", {}, modo="sql")
assert api.exceptAll(sql).count() + sql.exceptAll(api).count() == 0
sql.explain(mode="formatted")
sql.show(5, truncate=False)
r = correlacion_variables(d, variable_x="pm25", variable_y="pm10")
r.explain(mode="formatted")
r.select("zona_id", "estado", "correlacion_pearson", "cantidad_pares").show(truncate=False)
z = detectar_anomalias(d)
assert z.where("es_anomalia").count() == 1
z.where("es_anomalia").select("sensor_id", "valor", "z_score", "umbral_z").show(truncate=False)
s.stop()
PY
```

Identificar HashAggregate/Sort/Exchange; en S04, joins de pares/catálogos y
ventanas. Explicar que Exchange significa movimiento/repartición y potencial
shuffle; no demuestra comunicación entre máquinas en local[2]. Los planes
del millón están conservados en `benchmarks/resultados/j3-20261130/planes/`.

## Benchmark: qué medimos y qué concluimos

Se compara la misma operación (COUNT por sensor; agregado diario por serie),
no Q01 Mongo de diez documentos contra un agregado completo. Snapshot
`mongo-demo1m-20261130`: 1.000.008 filas existentes, hash y multiconjunto
coincidentes, 129 sensores y 39.644 grupos diarios. El promedio Mongo se
normaliza decimal HALF_UP a escala10 y se comprueba contra Spark.

Doce mediciones Spark (dos casos × dos variantes × tres repeticiones) y seis
Mongo (dos casos × tres). Spark shuffle8/2 con AQE=false, alternando orden y
verificando equivalencia **antes** de medir. No se tocaron algoritmos/índices.
No mejoró la mediana total con shuffle2: sensores 9.330633→9.690346 s;
diaria 9.960877→10.012074 s. No presentar la variante como una mejora robusta.

Mongo obtuvo medianas de pipeline 0.293844 y 5.342760 s. Sus costes medidos
incluyen cursor/red/normalización/huella/escritura; Spark incluye parseo/
validación/cachés/cálculo/escritura y excluye huellas posteriores. No son
latencias puras equivalentes del motor, ni demuestran superioridad universal.
JVM excluida y cachés del SO/servidor no controladas: ensayos calientes.
Variación: JIT/caché, tareas, datos, skew, E/S y otros procesos del equipo.

Fases Spark y todos los rangos/medias/desviaciones se conservan; fases Mongo
inseparables son NULL. Se usa perf_counter, acciones y escritura completa,
sin show como benchmark ni collect de millones. La matriz de cuatro tecnologías
no está cuantitativamente completa: faltan PG Fabio y Hive Dylan.

Comandos de reproducción completos: [protocolo](../benchmarks/protocolo.md)
y [README J3](../benchmarks/README.md). Para inspeccionar la evidencia existente:

```bash
python -m benchmarks.comparar benchmarks/resultados/j3-20261130/spark.json \
 benchmarks/resultados/j3-20261130/mongo.json --salida /tmp/defensa-comparacion-nueva.json
python -m json.tool benchmarks/resultados/j3-20261130/snapshot.json
python -m unittest discover -s spark/pruebas -p 'test_*.py' -v
```

No hace falta una base activa para inspeccionar esas cifras ya registradas.
Sí hace falta Mongo para repetir la extracción/medición. Cambiar las rutas de
salida en cada repetición; no borrar resultados ajenos para reutilizar nombres.

## Exportación y tramo demostrable

```bash
python -m spark.exportar --consulta S03 --entrada "$MUESTRA" --formato jsonl \
 --granularidad dia --salida /tmp/defensa-publicaciones --run-id defensa-S03 \
 --snapshot-id fixture-23-sinteticas
python -m json.tool /tmp/defensa-publicaciones/defensa-S03/manifiesto.json
```

Leer ambos formatos con `spark.publicacion.leer_publicacion`, tal como muestra
[integracion_fabio_spark.md](integracion_fabio_spark.md). Explicar `run_id`,
snapshot, parámetros, esquema decimal, null, cobertura, COMPLETADO y rechazo de
sobrescrituras. Exportar no equivale a almacenar en BD ni a un dashboard activo.
La prueba de integración automatizada recorre JSONL y Parquet de entrada,
contrato, consulta, exportación, lectura tipada y validación del manifiesto.

## Preguntas técnicas

| Pregunta | Respuesta breve y defendible |
|---|---|
| ¿Por qué Spark? | Permite expresar series/joins/ventanas sobre archivos con planes paralelos y exportación tipada; esta prueba local no demuestra que siempre sea más rápido. |
| ¿Por qué no hacerlo todo en PostgreSQL? | PG soporta mucha de esta analítica y da integridad; el proyecto exige comparar roles y procesamiento de archivos distribuido. No se midió aún PG, así que no afirmo que sea más lento. |
| ¿Por qué MongoDB? | Documentos de lecturas/eventos, evolución de campos y agregación; las referencias de catálogo requieren conciliación externa. |
| ¿Qué hace HDFS? | Guarda/replica bloques y ofrece un sistema de archivos distribuido; necesita Hive/MapReduce/Spark para estas consultas analíticas. |
| ¿Qué significa ejecución distribuida? | Tareas sobre particiones en ejecutores de distintos nodos; aquí se verificó paralelismo local, no ese despliegue multinodo. |
| ¿Qué es una transformación? | Construye un plan perezoso, como select/filter/groupBy/join; no ejecuta toda la operación inmediatamente. |
| ¿Qué es una acción? | Solicita ejecución/materialización: count, escritura, show; la validación también ejecuta una acción. |
| ¿Qué provoca un shuffle? | Redistribuir por clave u ordenar globalmente; suele aparecer en groupBy, joins no broadcast y ventanas. |
| ¿Cómo funciona un join? | Empareja claves; en S04 primero hay una media única por período/serie para evitar multiplicar observaciones. Full/left conservan cobertura sin pareja. |
| ¿Por qué ventanas? | Mantienen cada fila/período mientras calculan lag, media, conteo o desviación de su grupo. |
| ¿Qué significa correlación? | Pearson mide asociación lineal entre pares de medias, adimensional; requiere variación y soporte común. |
| ¿Correlación implica causalidad? | No; puede reflejar factores comunes, sesgo de cobertura o estacionalidad no controlados. |
| ¿Qué es un Z-score? | Distancia a la media en unidades de desviación muestral, calculada por sensor/serie tras centrar en decimal. |
| ¿Qué significa dato anómalo? | Candidato estadístico según umbral/configuración y línea base; no prueba error de sensor ni peligro ambiental. |
| ¿Qué ocurre con períodos sin mediciones? | No se inventan ceros; S06 no cruza huecos para variaciones/ventana completa; S04/S09 muestran soporte y estados. |
| ¿Cómo compararon años diferentes? | Solo celdas mes/día/hora UTC comunes, con igual peso por celda y cobertura de cada año; no se mueve febrero29. |
| ¿Cómo aseguraron calidad? | Contrato estricto de tipos/nulos/decimal/UTC, pruebas y huellas; calidad ambiental/revisiones y segunda fuente siguen con Edward. No se corrigen datos silenciosamente. |
| ¿Cómo midieron rendimiento? | Reloj monotónico, materialización total, tres repeticiones, planes/recursos/snapshot; fases inseparables quedan NULL. |
| ¿Qué optimización aplicaron? | Se ensayó reducir shuffle8→2 manteniendo AQE=false y equivalencia; no mejoró mediana total y no se impuso como configuración general. |
| ¿Qué ocurre si volumen crece ×100? | Deben medirse particiones, skew, shuffle/spills, formato/filtrado y recursos de clúster; el resultado local de un millón no valida cien millones. |

## Cierre de la preparación

Puedo demostrar seis métodos, SQL/API, contratos/errores, publicación/relectura,
el millón procesado y dos benchmarks equivalentes con resultados medidos. No
puedo acreditar dashboard/cuatro conexiones, Hadoop de dos nodos, S02/S05/S08,
dos fuentes independientes, años reales suficientes ni la comparación completa
de cuatro motores. Esos pendientes tienen responsables en
[cobertura_rubrica_sprint2.md](cobertura_rubrica_sprint2.md). Revisar esos límites
con el equipo antes de la exposición y practicar el recorrido con cronómetro.
