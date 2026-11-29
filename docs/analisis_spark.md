# Análisis Spark de Javier: S01, S03, S04 y S06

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
benchmark se desarrollan por bloques; S04 y S06 se documentan a continuación.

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

Falta validar con al menos un millón de registros realmente procesados y los
tamaños/fuentes exigidos, registrar plan/recursos y medir lectura, procesamiento
y escritura. Las pruebas locales no acreditan escalabilidad, rendimiento,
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
