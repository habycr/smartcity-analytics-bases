# Análisis Spark de Javier: S01, S03, S04, S06, S07 y S09

## Objetivo y alcance

S03 describe cómo evolucionan las mediciones disponibles por hora, día o mes
calendario UTC. Permite observar PM2.5, PM10, temperatura u otras variables
presentes en la entrada. No produce mediciones faltantes ni realiza predicciones.
Su implementación principal está en [S03.py](../spark/consultas/S03.py).

Se revisaron el enunciado oficial (pp. 15–16) y la división del sprint 2
(pp. 5 y 7): ambos asignan evolución temporal a Spark y la división la atribuye
a Javier. No hay discrepancia que cambie S03. Hora/día/mes es la concreción
del plan y de esta tarea. Edward conserva ETL, fuentes, S02/S08; Dylan,
Hadoop/Hive; Fabio, dashboard, S05/S10 y publicación. S04/S06/S07/S09 y el
benchmark se desarrollan por bloques; los seis análisis de Javier están
implementados y documentados aquí. El [benchmark J3](../benchmarks/RESULTADOS_J3.md)
ya midió Spark/MongoDB sobre 1.000.008 filas; PostgreSQL/Hive quedan pendientes.

## Entrada e integridad

Se recibe un DataFrame con
[`ESQUEMA_LECTURAS`](../spark/contrato.py), sin cambiarlo:

| Campos | Tipo Spark |
|---|---|
| `lectura_id`, `sensor_id`, `zona_id`, `tipo_sensor`, `variable`, `unidad`, `fuente` | string |
| `valor` | decimal(18,6) |
| `fecha_utc` | timestamp LTZ |
| `sintetico` | boolean |

La sesión debe tener `spark.sql.session.timeZone=UTC`. S03 reutiliza
`validar_lecturas` y la utilidad `instante_utc` existente en S01. No crea
sesiones, no lee archivos ni modifica la configuración recibida.

La entrada completa se valida antes de aplicar filtros: columnas obligatorias,
tipos exactos, nombres repetidos, nulos y strings vacíos se rechazan. Una fila
inválida fuera del período o de la zona seleccionados también produce error.
No hay imputación, descarte silencioso ni conversión a double. Las columnas
adicionales no intervienen en el cálculo.

Los IDs se mantienen como texto y los valores negativos se conservan conforme
a los contratos [MongoDB](contrato_mongo.md) y
[PostgreSQL/MongoDB](postgres/contrato_datos.md). La validación no concilia
catálogos, no verifica que una unidad corresponda físicamente a una variable
ni certifica que una etiqueta `sintetico=false` sea auténtica. Esas garantías
pertenecen al ETL y al manifiesto de Edward.

Al ejecutar esta tarea, `docs/contrato_sprint2.md` no existe localmente. Se
reutiliza la **propuesta** de entrada curated de [spark/README.md](../spark/README.md),
sin declararla un acuerdo aprobado por todo el equipo. Allí están el mapeo
de identificadores y la representación exacta de Decimal128/NUMERIC.

## Interfaz y filtros

```python
evolucion_temporal(
    lecturas, *, granularidad="dia", desde=None, hasta=None,
    zona_id=None, variable=None, sintetico=None, tipo_sensor=None,
)
```

| Parámetro | Semántica |
|---|---|
| `granularidad` | Exactamente `hora`, `dia` o `mes`; predeterminado `dia` |
| `desde` | Instante inclusivo; omitido, sin límite inferior |
| `hasta` | Instante exclusivo; omitido, sin límite superior |
| `zona_id`, `variable`, `tipo_sensor` | Comparación textual exacta; `None` omite cada filtro |
| `sintetico` | `None`: ambos; `True`: generados; `False`: observados según etiqueta |

Fechas externas: string ISO 8601 con zona explícita o `datetime` con zona.
Los offsets se normalizan a UTC; no se asume la zona local de la computadora.
Se exige `desde < hasta` cuando están ambos. Filtros textuales vacíos o de otro
tipo, booleanos simulados mediante `0`/`1`/strings y granularidades distintas
producen `ValueError`. Los parámetros se comprueban antes de procesar los datos.

Se añade `tipo_sensor` respecto de la firma de referencia porque facilita el
filtro del dashboard y mantiene separadas clasificaciones distintas. Todos
los filtros se combinan con AND. El filtrado ocurre antes de agrupar.

## Períodos UTC, dimensiones y fórmulas

`date_trunc` obtiene el inicio calendario del período: minuto/segundo cero
para hora, medianoche para día, primer día a medianoche para mes. Los meses
mantienen año y mes; enero de 2025 y enero de 2026 son períodos distintos.
No se aproxima un mes como treinta días. Véase la
[API oficial de date_trunc](https://spark.apache.org/docs/4.0.1/api/python/reference/pyspark.sql/api/pyspark.sql.functions.date_trunc.html).

Un grupo es la combinación de período, zona, tipo de sensor, variable, unidad,
fuente y `sintetico`. Combina sensores compatibles dentro de esa misma serie,
sin promediar primero por sensor. Separar unidad evita sumar °C y °F, por
ejemplo; S03 no convierte unidades. La homologación de condiciones de referencia
debe ocurrir en el ETL: una etiqueta canónica de unidad por sí sola no la prueba.

Para las filas seleccionadas de cada grupo, con valores `v₁, …, vₙ`:

- `cantidad_lecturas = n = COUNT(*)`.
- `valor_promedio = (v₁ + … + vₙ) / n = AVG(valor)`.
- `valor_minimo = MIN(valor)` y `valor_maximo = MAX(valor)`.

Cada fila tiene el mismo peso. Un sensor que envía más frecuentemente aporta
más observaciones al promedio; el resultado no es una media ponderada por
duración, superficie ni población. Toda fila duplicada vuelve a contar y puede
cambiar el promedio. Se conserva la política de S01: no se deduplica por ID,
ni por sensor/instante, ni se elige una revisión. Edward debe resolver y reportar
duplicados antes de publicar curated.

Con entrada decimal(18,6), Spark 4.0.1 devuelve `AVG` como decimal(22,10) y
mantiene MIN/MAX en decimal(18,6). El cociente se expresa a diez decimales con
el redondeo nativo HALF_UP; no se aplica un redondeo adicional a seis ni un
paso por float. Ejemplo probado: `0.000002 / 3 = 0.0000006667`.
Las reglas están en [Average.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Average.scala)
y [decimalExpressions.scala](https://github.com/apache/spark/blob/v4.0.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/decimalExpressions.scala).
La CLI y las pruebas habilitan ANSI para que los desbordamientos produzcan
error; los llamadores directos deben conservar esa configuración. S03 usa
las operaciones nativas y no altera el modo ANSI de la sesión recibida.

Los límites seleccionan instantes `[desde, hasta)`, no períodos completos.
Por ejemplo, desde `00:30Z` hasta `01:00Z` puede devolver una fila con
`periodo_inicio=00:00Z` y únicamente las observaciones de esa media hora.
Fabio debe mostrar el rango efectivo para identificar estos períodos parciales.

Solo se devuelven períodos observados. Ausencia de fila significa falta de
observaciones seleccionadas, no concentración cero. Un DataFrame vacío
devuelve cero filas con el mismo esquema. No se interpolan huecos.

## Salida estable

| Columna, en orden | Tipo Spark | Interpretación |
|---|---|---|
| `periodo_inicio` | timestamp LTZ | Inicio calendario UTC |
| `zona_id` | string | Zona exacta del contrato |
| `tipo_sensor` | string | Clasificación conservada |
| `variable` | string | Magnitud de la serie |
| `unidad` | string | Unidad propia de esa serie y sus estadísticos |
| `fuente` | string | Procedencia separada por grupo |
| `sintetico` | boolean | Naturaleza de las filas del grupo |
| `cantidad_lecturas` | long | Observaciones, incluidos duplicados |
| `valor_promedio` | decimal(22,10) | Media por lectura |
| `valor_minimo` | decimal(18,6) | Menor valor observado |
| `valor_maximo` | decimal(18,6) | Mayor valor observado |

Orden ascendente por las siete primeras columnas, en ese mismo orden;
las cadenas usan la comparación binaria predeterminada de Spark. No hay
empates entre claves de grupos distintos. El esquema Spark marca los campos
agrupados y estadísticos como nullable por su inferencia estática; el conteo
es no nullable. La entrada con nulos se rechaza antes de agrupar.
Fuente y naturaleza son parte de la clave: un agregado no mezcla ambas marcas.

## Ejecución y resultado verificable

Instalar y activar las variables del [README](../spark/README.md). Desde la raíz:

```bash
/tmp/smartcity-spark-venv/bin/python -m spark.cli \
  --consulta S03 --granularidad dia \
  --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl \
  --desde 2025-01-01T00:00:00Z --hasta 2025-01-02T00:00:00Z \
  --zona-id DEMO-Z1 --variable pm25 --tipo-sensor particulas --datos sinteticos
```

Devuelve una fila de fuente `SIMULACION prueba unitaria S01 v1`, con
`sintetico=true`, `periodo_inicio=2025-01-01T00:00:00Z`, `cantidad_lecturas=3`,
`valor_promedio=5.4068926667`, `valor_minimo=-0.125000`,
`valor_maximo=12.345678`, `variable=pm25` y `unidad=µg/m³`.
Control manual: `(-0.125000 + 12.345678 + 4.000000) / 3`.
Cambiar `--granularidad` a `hora` o `mes` ejecuta esas variantes.
`--limite` afecta la tabla presentada después del análisis completo.

## DataFrame API, SQL y ejecución distribuida

Filtros, `withColumn(date_trunc)`, `groupBy().agg()` y `orderBy()` son
transformaciones perezosas. `validar_lecturas` desencadena un `count()`
limitado a encontrar una fila inválida y devuelve solo un escalar a Python.
`show()` en la CLI, `collect()` de resultados pequeños en las pruebas y
una futura escritura desencadenan el agregado. No hay listas masivas, UDF
Python ni pandas en el procesamiento de S03.

La agregación admite combinación parcial en ejecutores, intercambio por las
claves y ordenamiento global final. La validación requiere revisar toda la
entrada válida; puede implicar otra lectura del snapshot antes del agregado.
No se añade caché automáticamente: quien reutilice la instantánea decide su
persistencia y particionado de acuerdo con memoria y filtros. Evitar acciones
extra de conteo en S03 conserva ese coste visible para el futuro benchmark.
El plan se puede inspeccionar con `resultado.explain(mode="formatted")`.

[test_s03.py](../spark/pruebas/test_s03.py) crea una vista temporal de una
muestra artificial y ejecuta SQL independiente para las tres granularidades:

```sql
SELECT date_trunc('DAY', fecha_utc) AS periodo_inicio,
       zona_id, tipo_sensor, variable, unidad, fuente, sintetico,
       COUNT(*) AS cantidad_lecturas, AVG(valor) AS valor_promedio,
       MIN(valor) AS valor_minimo, MAX(valor) AS valor_maximo
FROM s03_contraste
WHERE fecha_utc >= TIMESTAMP '2025-01-01 00:00:00Z'
  AND fecha_utc < TIMESTAMP '2025-02-01 00:00:00Z'
  AND zona_id = 'DEMO-Z1' AND variable = 'pm25'
  AND tipo_sensor = 'particulas' AND sintetico = true
GROUP BY date_trunc('DAY', fecha_utc), zona_id, tipo_sensor,
         variable, unidad, fuente, sintetico
ORDER BY periodo_inicio, zona_id, tipo_sensor, variable, unidad, fuente, sintetico;
```

La vista se elimina al terminar. Se comparan esquema, valores y orden contra
DataFrame API, además de expectativas numéricas explícitas independientes.
No se crea una base permanente ni otra implementación pública de S03.

## Límites e integración pendiente

La muestra JSONL existente contiene ocho lecturas inventadas de PM2.5. Las
fixtures adicionales se construyen en memoria y están rotuladas `SIMULACION`;
los casos con etiqueta `False` solo comprueban separación y filtros. Ninguno
acredita observaciones reales de temperatura ni fuentes reales adicionales.

- **Edward:** confirmar contrato común y entregar curated, snapshot, manifiesto,
  reporte de calidad, procedencia y cobertura. Debe validar catálogos, revisiones,
  unidades y las marcas real/sintético; publicar las variables efectivamente
  disponibles. La propuesta no garantiza aún esas condiciones en producción.
- **Dylan:** confirmar rutas, permisos y particiones HDFS y compatibilidad de
  versiones con su despliegue; ejecutar sobre esa infraestructura.
- **Fabio:** consumir una serie por las dimensiones documentadas, conservar
  unidades y marca sintética, representar huecos y períodos parciales, y añadir
  metadatos de publicación (granularidad, filtros, snapshot, run_id y origen
  Spark). No promediar promedios de períodos sin sus conteos ni fusionar
  unidades/fuentes sin una política explícita.

J3 validó el procesamiento de 1.000.008 filas, 341.318.548 bytes JSONL sin
compresión y planes/recursos/fases medidos en local[2]. Dos fuentes
independientes y la integración multinodo siguen pendientes. Las pruebas
pequeñas de este análisis no acreditan por sí mismas escalabilidad, rendimiento,
cobertura temporal ni integración entre motores. Resultados reales de esta
fase: [RESULTADOS_S03.md](../spark/pruebas/RESULTADOS_S03.md).

## S04: correlación entre variables

**Pregunta:** ¿cómo covarían linealmente dos magnitudes en los mismos períodos
y zonas? [S04.py](../spark/consultas/S04.py) recibe el mismo contrato y reutiliza
S03 para calcular una media decimal por período. Interfaz:

```python
correlacion_variables(
    lecturas, *, variable_x, variable_y, granularidad="dia",
    desde=None, hasta=None, zona_id=None, sintetico=None,
    unidad_x=None, unidad_y=None, tipo_sensor_x=None, tipo_sensor_y=None,
    min_pares=3,
)
```

Las variables deben ser distintas; `min_pares` es entero >=2, predeterminado
3. Hora/día/mes, fechas UTC y `[desde,hasta)` conservan la semántica de S03.
Cada serie requiere una única combinación unidad/tipo por zona, fuente y
naturaleza en el intervalo. Si hay varias, se rechaza la ambigüedad y deben
seleccionarse `unidad_x/y` y/o `tipo_sensor_x/y`. No se convierten unidades.
Las unidades X e Y pueden diferir: Pearson compara magnitudes distintas.

**Política de procedencia:** solo se emparejan la misma `zona_id`, `fuente`
y marca `sintetico`. Dos fuentes distintas producen cobertura separada sin
correlación, aunque coincidan sus horas. Correlacionar fuentes complementarias
requerirá una política explícita de integración con Edward; no renombrar una
fuente para forzar el join. No hay joins entre zonas ni asignación de ciudades.

Un par representa las medias X/Y de un mismo período calendario UTC. Tras
comprobar unicidad de unidad/tipo, hay como máximo una fila por lado y clave
de emparejamiento. Duplicados de lecturas pesan en la media previa y su conteo,
sin multiplicar filas del join. Solo los períodos completos en ambos lados
contribuyen al coeficiente; cada par tiene igual peso.

Se usa `corr`, Pearson: `r = sum((x-x̄)(y-ȳ)) /
sqrt(sum((x-x̄)²) * sum((y-ȳ)²))`. Las medias y el centrado se calculan en
decimal; las diferencias centradas se convierten explícitamente a double para
el algoritmo nativo. Esto evita perder diferencias pequeñas por convertir
directamente valores de gran magnitud. Pearson es aproximado en coma flotante.
Referencia: [corr de Spark 4.0.1](https://spark.apache.org/docs/4.0.1/api/python/reference/pyspark.sql/api/pyspark.sql.functions.corr.html).

La salida es una fila por zona/fuente/naturaleza presentes en cualquiera de
las variables, con `variable_x/y`, `unidad_x/y`, `tipo_sensor_x/y`,
`granularidad`, `min_pares`, `cantidad_pares`, `correlacion_pearson`,
`periodos_x/y`, `cantidad_lecturas_x/y`, `primer_periodo_x/y`,
`ultimo_periodo_x/y`, `primer_periodo_comun`, `ultimo_periodo_comun` y `estado`.
Los conteos son long; Pearson es double; extremos temporales son timestamps.
Orden: zona, fuente, sintetico. Cero conteos indica ausencia, nunca se imputan
valores medidos. Si ambas variables están ausentes se devuelve un esquema vacío
estable; si solo falta una se conserva la fila de cobertura.

Estados: `variable_ausente`, `sin_pares`, `muestra_insuficiente`,
`serie_constante`, `no_calculable` o `calculada`. En los cinco primeros Pearson
es NULL, nunca un cero ficticio. Un cero calculado sí puede ser un resultado
válido. Se mantienen cobertura y conteos incluso si el coeficiente no existe.
La dispersión y el tamaño se comprueban antes de aportar valores a `corr`;
así una serie constante no activa una división por cero con ANSI habilitado.

**Interpretación:** correlación no implica causalidad. Tres pares son solo
un mínimo operativo, no evidencia de significancia; un coeficiente alto no
prueba una relación causal. Autocorrelación temporal, cobertura espacial,
muestreo desigual y pares ausentes pueden sesgar el análisis. No se extrapola.
Las pruebas contrastan 1, -1, 0, constantes, alineación, fuentes y unidades,
duplicados, precisión, particiones y SQL independiente.

```bash
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S04 \
  --entrada spark/datos_muestra/correlacion_tendencias_sinteticas.jsonl --formato jsonl \
  --variable-x pm25 --variable-y pm10 --granularidad dia
```

La muestra contiene ocho lecturas sintéticas, cuatro pares con X=1,2,3,4 e
Y=2,4,6,8 en días 1,2,3,5 de enero de 2025: se espera Pearson 1. No demuestra
una relación ambiental observada. La comprobación de ambigüedad añade una
acción escalar a la validación; agregaciones, joins, ventanas de centrado y
ordenamiento restantes son transformaciones perezosas. Reutilizar/cachear
la entrada corresponde al llamador; los joins y shuffles deben medirse a escala.

## S06: tendencias históricas y huecos calendario

**Pregunta:** ¿cuánto cambia la media respecto al período anterior y cuál es
su media móvil? [S06.py](../spark/consultas/S06.py) reutiliza S03:

```python
tendencias_temporales(
    lecturas, *, granularidad="dia", ventana_periodos=3,
    desde=None, hasta=None, zona_id=None, variable=None, sintetico=None,
    tipo_sensor=None,
)
```

`ventana_periodos` es un entero positivo. Cada serie conserva zona, tipo,
variable, unidad, fuente y naturaleza. `lag` obtiene el valor y timestamp
anteriores **observados**, y `timestamp_add` comprueba si representan períodos
calendario contiguos. Diciembre→enero es válido; día 1→día 3 tiene un hueco.

`variacion_absoluta = media_actual - media_anterior`. Solo se calcula entre
períodos contiguos. `variacion_porcentual = 100 * variacion_absoluta /
media_anterior`, con denominador con su signo; NULL si es cero, falta el
anterior o hay un hueco. El valor previo observado sigue visible para auditar
el hueco, pero no se presenta como comparación consecutiva.

La ventana usa `rowsBetween(1-k,0)` sobre períodos observados. Se emite
`promedio_movil` **solo** si hay k períodos y el inicio coincide con el inicio
calendario esperado: garantiza k períodos consecutivos, sin rellenar ceros.
Los primeros k-1 resultados y las ventanas que cruzan huecos tienen NULL.
Después de recuperar k períodos consecutivos vuelve a calcularse.
La media móvil pondera por igual cada media periódica, no cada lectura.
`cantidad_lecturas_ventana` muestra cuántas observaciones originan esos valores.
Los filtros se aplican antes de crear ventanas, sin usar historia exterior.

Se conservan las once columnas S03 y se añaden `periodo_anterior`,
`valor_anterior`, `periodos_consecutivos`, `variacion_absoluta`,
`variacion_porcentual`, `periodos_ventana`, `inicio_ventana`,
`cantidad_lecturas_ventana`, `ventana_completa`, `promedio_movil`,
`cobertura_inicio`, `cobertura_fin`, `periodos_observados`, `granularidad`
y `ventana_periodos`. Media móvil decimal(26,14), variación absoluta
decimal(23,10), porcentaje decimal(38,10), con redondeo HALF_UP nativo a la
escala de salida. No hay conversiones a double. Orden temporal seguido de
las dimensiones de serie. `periodos_consecutivos` es NULL en la primera fila.

```bash
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S06 \
  --entrada spark/datos_muestra/correlacion_tendencias_sinteticas.jsonl --formato jsonl \
  --variable pm25 --ventana-periodos 3 --granularidad dia
```

Para X=1,2,3,4 en días 1,2,3,5, la media móvil es NULL,NULL,2,NULL; las
variaciones absolutas son NULL,1,1,NULL. El cuarto período es observado pero
no consecutivo. Las pruebas cubren crecimiento, descenso, constantes, cero,
negativos, cambios de calendario, pesos, aislamiento de series y particiones.

Se usan ventanas distribuidas por serie: requieren intercambio y ordenamiento,
y una serie muy concentrada puede limitar paralelismo. S06 añade únicamente
transformaciones a la validación S03. Es descripción histórica, no una
predicción validada. Fuente, calidad y cobertura dependen de Edward; rutas y
recursos de Dylan; Fabio debe representar NULL y los indicadores de cobertura.

## S07: anomalías estadísticas por sensor

**Pregunta:** ¿qué lecturas son atípicas respecto a la muestra seleccionada
de su propio sensor? [S07.py](../spark/consultas/S07.py) conserva las diez
columnas originales del contrato y todas las filas, incluidos duplicados.

```python
detectar_anomalias(
    lecturas, *, umbral_z=3.0, min_observaciones=3,
    desde=None, hasta=None, zona_id=None, variable=None, sintetico=None,
    tipo_sensor=None,
)
```

El umbral debe ser numérico, finito y positivo; el mínimo, entero >=2.
Filtros `[desde,hasta)`, zonas y fechas externas conservan la semántica UTC.
Se reutilizan `validar_lecturas` e `instante_utc`. El pequeño filtro interno
sin agregación se comparte con S09; no cambia el contrato ni el ETL.

La línea base separa `sensor_id`, zona, tipo, variable, unidad, fuente y
naturaleza. Para n lecturas de cada grupo:

```text
media = sum(x_i)/n
s = sqrt(sum((x_i-media)^2)/(n-1))       # desviación muestral
z_i = (x_i-media)/s
es_anomalia = abs(z_i) >= umbral_z
```

Son estadísticas **internas**: la candidata y los duplicados participan en su
propia línea base, utilizando todos los instantes seleccionados. No hay una
ventana causal, entrenamiento externo ni prevención de enmascaramiento por
múltiples atípicos. No es una clasificación en línea de lecturas futuras.

La media usa decimal(22,10), con redondeo nativo HALF_UP a diez decimales.
Se resta a `valor` en decimal antes de convertir
las diferencias a double; `stddev_samp` de esas diferencias es la misma
desviación por invariancia ante traslación. El centrado evita perder cambios
de una millonésima al convertir valores cercanos a 10^12 directamente a
double. Desviación y Z-score siguen siendo aproximaciones de coma flotante.
No se cambia el `valor` original decimal(18,6). Referencia:
[stddev_samp de Spark](https://spark.apache.org/docs/4.0.1/api/python/reference/pyspark.sql/api/pyspark.sql.functions.stddev_samp.html).

La salida agrega `cantidad_observaciones` (long), `media_grupo`
(decimal(22,10)), `desviacion_estandar` y `z_score` (double), `es_anomalia`
(boolean nullable), `estado`, `umbral_z` y `min_observaciones`.
Con n menor al mínimo: estado `muestra_insuficiente`, Z y clasificación NULL.
Con muestra suficiente y s=0: `grupo_constante`, también NULL. Una observación
no evaluable no se etiqueta False. Si es evaluable: `evaluada`, booleano según
el umbral inclusivo. Nunca se divide por cero. Orden por fecha, sensor, ID y
resto de atributos originales para resolver empates; duplicados idénticos
permanecen como filas idénticas, sin deduplicación implícita.

El umbral predeterminado 3 es una heurística conservadora de tres desviaciones,
no un límite ambiental ni una probabilidad validada. Sus supuestos de normalidad
e independencia no se verifican automáticamente. El redondeo de la media y
la precisión double pueden influir en clasificaciones muy próximas al umbral.
En un Z-score interno con
desviación muestral, el máximo posible es `(n-1)/sqrt(n)`; con n<=10 el umbral
3 no puede detectar ni siquiera un único extremo. El mínimo 3 permite estimar
estadísticos, pero no garantiza potencia de detección. Se reporta n para hacerlo
visible. Umbrales y clasificación cerca del límite dependen de precisión double.

**Una anomalía estadística no necesariamente es un evento ambiental peligroso.**
Puede reflejar un fenómeno real, error de medición, fallo del sensor o una
observación poco frecuente. S07 no genera alertas/incidentes, no elimina datos
ni altera lecturas. Requiere revisión del dominio y de calidad junto a Edward.

```bash
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S07 \
  --entrada spark/datos_muestra/anual_anomalias_sinteticas.jsonl --formato jsonl \
  --zona-id DEMO-Z-ANOM --umbral-z 3 --min-observaciones 3
```

Las once filas sintéticas de esa zona son diez ceros y un 100. Se espera
un candidato: `z=10/sqrt(11)≈3.0151134458`; s=`100/sqrt(11)`.
Las pruebas verifican además [-1,0,1] (media 0, s=1), umbral exactamente 1,
constantes, muestras pequeñas, negativos, duplicados, precisión y particiones.
La validación es una acción; las ventanas y ordenamiento restantes son
transformaciones. Cada grupo requiere distribuir/ordenar sus filas; sensores
concentrados y líneas base muy largas deben evaluarse en el benchmark futuro.

## S09: comparación anual con soporte temporal homólogo

**Pregunta:** ¿cuánto cambia una variable entre períodos comparables de dos
años sobre las mismas celdas observadas? [S09.py](../spark/consultas/S09.py):

```python
comparacion_anual(
    lecturas, *, anio_base, anio_comparacion, perfil="mes", min_celdas=1,
    zona_id=None, variable=None, sintetico=None, tipo_sensor=None,
)
```

Años enteros 1..9999, base estrictamente anterior al comparado. `perfil` admite
`mes` o `hora`; mínimo de celdas comunes entero >=1. Los años delimitan la
población; S09 no admite `desde/hasta` ni la granularidad de S03. La CLI rechaza
esos argumentos para evitar filtros asimétricos entre años. Se valida toda
la entrada antes de seleccionar los años y dimensiones.

**Homologación explícita:** se calcula una media decimal por año, mes,
día del mes y hora UTC, separando zona, tipo, variable, unidad, fuente y
naturaleza. Así una celda tiene una fila única, aunque haya varios sensores,
frecuencias o duplicados. Se emparejan únicamente celdas con el mismo mes,
día y hora, y las mismas dimensiones de serie. El join es uno a uno.
No se convierten unidades ni se emparejan fuentes/zonas distintas.

- `perfil=mes`: una comparación por mes; enero con enero, nunca con febrero.
- `perfil=hora`: una comparación por mes y hora UTC del día; cada par conserva
  además el mismo día del mes. No equivale a un perfil local por día de semana.

Ambas medias comparadas se calculan **solo sobre celdas comunes**, con el
mismo peso para cada celda. Esta decisión evita que el año con más frecuencia
de envío pese más. No son los promedios de todas las lecturas ni de años
completos. Se conservan conteos originales totales y usados para mostrarlo.
Por ejemplo, base días 1,2,3 con valores 10,100,30 y comparado días 1,3 con
20,60 produce medias comparadas 20 y 40 sobre días 1 y 3; el 100 no tiene par.

```text
promedio_base = media de medias horarias comunes del año base
promedio_comparacion = media de medias horarias comunes del año posterior
variacion_absoluta = promedio_comparacion - promedio_base
variacion_porcentual = 100 * variacion_absoluta / promedio_base
```

Base cero implica porcentaje NULL; no se sustituye por cero. El denominador
conserva su signo. Medias decimal(26,14), diferencia decimal(27,14), porcentaje
decimal(38,10), con redondeo HALF_UP nativo a esas escalas. Ningún valor medido
pasa por float. Fracciones de cobertura sí son double.

La salida identifica las seis dimensiones de serie, `mes`, `hora` (NULL en
perfil mensual), `anio_base`, `anio_comparacion`, `perfil`, `min_celdas` y:

| Columnas | Significado |
|---|---|
| `celdas_base/comparacion`, `dias_base/comparacion` | Disponibilidad antes de intersectar años |
| `lecturas_totales_base/comparacion` | Filas originales en esos períodos |
| `primer_instante_base/comparacion`, `ultimo_instante_base/comparacion` | Límites observados, no supuestos |
| `cantidad_celdas_comunes`, `dias_comunes` | Soporte temporal compartido |
| `cantidad_lecturas_base/comparacion` | Filas usadas dentro de celdas comunes |
| `celdas_esperadas_base/comparacion` | Horas calendario del mes, o días del mes para un perfil horario |
| `cobertura_coincidente_base/comparacion` | Celdas comunes / celdas esperadas de cada año |
| `comparable`, `estado` | Elegibilidad mínima y calidad de cobertura |
| `promedio_base/comparacion`, `variacion_absoluta/porcentual` | Indicadores sobre soporte común |

Los conteos son long y los campos calendario/parámetros, enteros. Se ordena
por mes, hora y dimensiones de serie. `sin_anio_base`, `sin_anio_comparacion`,
`sin_celdas_comunes` y `cobertura_insuficiente` conservan cobertura, pero todos
los indicadores comparados son NULL. No se genera una comparación ficticia.
Si no existen filas de ninguno de los años seleccionados, la salida es vacía
con esquema estable. Los ceros de conteo representan ausencia, no mediciones.

Con soporte suficiente, estado `completa` únicamente si todas las celdas
esperadas de ambos años están presentes y emparejadas; en otro caso `parcial`.
Un mínimo 1 permite un contraste descriptivo de una celda, **no** validar
representatividad mensual/anual. `comparable=true` significa mismo soporte
parcial suficiente para el mínimo solicitado; no que sean años completos.
Igual conteo de registros jamás se usa para inferir igual cobertura.
El 29 de febrero queda sin pareja si el otro año no es bisiesto y se refleja
en disponibilidad y denominadores. No se reasigna al día 28.

```bash
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S09 \
  --entrada spark/datos_muestra/anual_anomalias_sinteticas.jsonl --formato jsonl \
  --anio-base 2025 --anio-comparacion 2026 --perfil-anual mes \
  --zona-id DEMO-Z1 --variable pm25 --datos sinteticos
```

En la muestra, tres celdas de enero tienen medias 1,2,3 frente a 2,4,6:
promedios 2 y 4, variación 2 y 100%, estado parcial, cobertura 3/744 por año.
Con `--perfil-anual hora`, la hora 0 tiene cobertura 3/31 del perfil.
Son **datos inventados de dos años**, no un segundo año real descargado.
Las pruebas incluyen SQL independiente, bisiesto, cobertura desigual,
ausencias, variaciones, ceros, dimensiones, duplicados, precisión y particiones.

La validación es una acción; agregaciones horarias, joins de catálogo/pares,
estadísticas y sort son transformaciones perezosas. El filtrado de años puede
aprovechar particiones de Edward/Dylan en curated, pero primero se valida toda
la entrada recibida. Shuffles, joins y reutilización sin persistencia deben
medirse con la instantánea final. No se afirma escalabilidad desde local[2].

Para integrar con Fabio hay que mostrar perfil, meses/horas, soporte usado,
estado y cobertura junto a la variación. Las mismas celdas no controlan
estacionalidad intradiaria, festivos, días de semana, cambios del catálogo
o condiciones ambientales; tampoco prueban causalidad. Edward debe entregar
fuentes, calidad y años reales suficientes; Dylan, catálogos estables y HDFS.
Las seis consultas de Javier están implementadas. J3 midió el millón existente,
verificó equivalencia con MongoDB y ensayó shuffle=8/2 sin mejora de mediana
total; [matriz tecnológica](comparacion_tecnologica.md). J4 publica salidas con
run_id según [contrato propuesto](contrato_salidas_spark.md). Quedan curated,
dos fuentes, años suficientes y consumo integrado por Fabio. Evidencia S07/S09:
[RESULTADOS_S07_S09.md](../spark/pruebas/RESULTADOS_S07_S09.md).


## Actualización de integración — 02/12/2026

El texto y benchmark J3 anteriores se conservan como historial. El cierre actual
ejecutó ETL real desde HDFS (2.071.956 aceptadas), S01–S10 nuevas en Ubuntu,
publicaciones y tres recálculos desde dashboard, con EPA/NOAA y SIM identificada.
PostgreSQL privado tiene dos millones EPA; Hive consulta el snapshot HDFS nuevo.
El benchmark ya incluye cuatro motores sobre los mismos dos millones EPA; no
sustituye retrospectivamente los resultados J3 ni iguala índices/formatos/cachés.
Ver [informe A–N](informe_cierre_integral_20261202.md),
[contrato propuesto](contrato_sprint2.md) y [reproducción](../cierre/README.md).
S04 permanece sintético; S09 compara cobertura NOAA 2024/2025, con cautela sobre
porcentajes Celsius y años incompletos. El acceso PostgreSQL compartido sigue
BLOCKED y la defensa oral/revisión AF/AC son pendientes humanos.
