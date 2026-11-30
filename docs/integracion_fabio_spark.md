# Integración Spark para Fabio — propuesta

Contrato pendiente de revisión conjunta: [contrato_salidas_spark.md](contrato_salidas_spark.md).
Javier entrega archivos analíticos y manifiestos; Fabio define adaptadores,
almacenamiento definitivo y dashboard. No hay conexión automática a BD ni
interfaz implementada por este módulo.

## Ejecutar las seis consultas

Preparar el entorno privado de [benchmarks/README.md](../benchmarks/README.md)
(para solo Spark basta `spark/requirements.txt`). Desde la raíz, con `python`
apuntando a ese entorno y JAVA_HOME Java 17:

```bash
export PYSPARK_PYTHON=/tmp/smartcity-spark-venv/bin/python
export SPARK_LOCAL_IP=127.0.0.1
export JAVA_HOME=/tmp/smartcity-jdk17
export PATH="/tmp/smartcity-spark-venv/bin:$PATH"

python -m spark.exportar --consulta S01 \
 --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl \
 --salida /tmp/fabio-spark --run-id demo-S01 --snapshot-id ocho-DEMO-sinteticas
python -m spark.exportar --consulta S03 --granularidad dia \
 --entrada spark/datos_muestra/anual_anomalias_sinteticas.jsonl --formato jsonl \
 --salida /tmp/fabio-spark --run-id demo-S03 --snapshot-id veintitres-DEMO-sinteticas
python -m spark.exportar --consulta S04 --variable-x pm25 --variable-y pm10 \
 --entrada spark/datos_muestra/anual_anomalias_sinteticas.jsonl --formato jsonl \
 --salida /tmp/fabio-spark --run-id demo-S04 --snapshot-id veintitres-DEMO-sinteticas
python -m spark.exportar --consulta S06 --ventana-periodos 3 \
 --entrada spark/datos_muestra/anual_anomalias_sinteticas.jsonl --formato jsonl \
 --salida /tmp/fabio-spark --run-id demo-S06 --snapshot-id veintitres-DEMO-sinteticas
python -m spark.exportar --consulta S07 --umbral-z 3 --min-observaciones 3 \
 --entrada spark/datos_muestra/anual_anomalias_sinteticas.jsonl --formato jsonl \
 --salida /tmp/fabio-spark --run-id demo-S07 --snapshot-id veintitres-DEMO-sinteticas
python -m spark.exportar --consulta S09 --anio-base 2025 --anio-comparacion 2026 \
 --entrada spark/datos_muestra/anual_anomalias_sinteticas.jsonl --formato jsonl \
 --salida /tmp/fabio-spark --run-id demo-S09 --snapshot-id veintitres-DEMO-sinteticas
```

Todas esas entradas son artificiales. No presentan observaciones urbanas reales.
Para curated, sustituir entrada/formato/snapshot-id y usar IDs de ejecución
nuevos. No concatenar exportaciones PG/Mongo de las mismas observaciones sin
conciliación. Edward debe entregar manifiesto de fuente, tamaño, conteos y
políticas de calidad; un snapshot_id escrito a mano no demuestra esos atributos.

## Leer sin perder tipos

```python
from pyspark.sql import SparkSession
from spark.publicacion import leer_publicacion

s = (SparkSession.builder.master("local[2]")
     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
df, manifiesto = leer_publicacion(s, "/tmp/fabio-spark/demo-S03", "parquet")
df.printSchema()
df.select("periodo_inicio", "zona_id", "variable", "valor_promedio").show()
# Alternativa: mismo esquema nativo después de interpretar strings Decimal/UTC.
json_df, _ = leer_publicacion(s, "/tmp/fabio-spark/demo-S03", "jsonl")
s.stop()
```

Un adaptador sin Spark puede recorrer los `part-*.json` en streaming. Usar
`decimal.Decimal` para campos decimal según esquema; no `float`. Leer timestamps
con zona explícita. Mantener null y booleanos como tales. No prometer orden de
particiones: aplicar el orden requerido para la tabla/gráfico. No cargar S07
completo en el navegador; paginar o agregar en el adaptador de Fabio.

## Selección para gráficos y tablas

| Salida | Ejemplo concreto de presentación | Interpretación obligatoria |
|---|---|---|
| S01 | barras sensor_id/cantidad_lecturas; 3/3/2 en muestra de ocho | conteos de lecturas, no volumen en bytes; desempatar sensor ASC |
| S03 | eje X periodo_inicio; Y valor_promedio; serie zona/variable/unidad/fuente/naturaleza | unidad en eje, cantidad/min/max en tooltip; no rellenar huecos con cero |
| S04 | tabla o punto r con zona, variables, unidades y cantidad_pares | mostrar estado/cobertura; muestra anual da r=1 y seis pares; otra serie carece de Y |
| S06 | período/media/medio móvil y variación | graficar móvil solo si ventana_completa; no unir variación a través de huecos |
| S07 | valor por fecha y candidatos es_anomalia=true; n/media/Z como detalle | muestra: un candidato entre once del grupo; NULL sin clasificación; no alerta ambiental normativa |
| S09 | medias base/comparación por mes, barras de cobertura | muestra pm25: 2 frente a 4, +100%, solo 3/744 celdas por año; etiqueta parcial |

S04 no usa una unidad común ficticia; X/Y tienen sus unidades separadas y r es
adimensional. S06 porcentaje es adimensional, móvil conserva la unidad de la
variable. S07 Z es adimensional y su umbral es estadístico. S09 variación
absoluta conserva unidad y porcentaje no existe con base cero. `sintetico=false`
es una etiqueta de entrada, no una garantía independiente de calidad.

## Filtros y actualización

Filtros de cálculo: zona exacta, `--datos todos|reales|sinteticos`, fechas
`[desde,hasta)` en todas salvo S09. Variable/tipo en S03/S06/S07/S09. S04 recibe
variables X/Y, unidades/tipos por lado. S09 recibe dos años y perfil mes/hora;
no acepta rango de fechas arbitrario. Revisar `python -m spark.exportar --help`.

Aplicar filtros visuales a una tabla ya agregada no reproduce necesariamente
el cálculo: una media móvil, correlación o línea base S07 debe recalcularse con
los filtros de entrada deseados. El manifiesto permite distinguirlo. No mostrar
como actual una salida cuyo snapshot o filtros difieren de la selección.

Para actualizar: nueva instantánea versionada → ejecutar consulta con parámetros
explícitos y NUEVO run_id → validar COMPLETADO/conteo/esquema → revisar cobertura
y valores → actualizar el puntero de «último resultado aprobado» en el adaptador
de Fabio. Mantener ejecuciones anteriores para trazabilidad; no sobrescribir ni
elegir «la primera carpeta». Mostrar origen **Apache Spark**, consulta, run_id,
fecha de publicación, fuente/naturaleza y período real. La fecha del run no
equivale a la fecha de las observaciones.

Pendientes Fabio: probar adaptación, paginación, filtros, visualización y
almacenamiento acordado; Edward: curated/calidad/segunda fuente; Dylan:
rutas HDFS y catálogo. El éxito de la exportación no acredita el dashboard
integrado ni conectividad con cuatro tecnologías.
