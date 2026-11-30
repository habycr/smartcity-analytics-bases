# Protocolo experimental J3, versión 1

Propuesta de Javier para incorporar los aportes de Fabio (PostgreSQL) y Dylan
(Hive); pendiente de revisión del equipo. No modifica el contrato común ni el
ETL de Edward. Las consultas Mongo históricas Q01–Q10 quedan intactas.

## Población y operaciones

Una ejecución usa una instantánea identificada, su manifiesto y filtros AND.
Fechas UTC `[desde,hasta)`, zona exacta y booleano `sintetico`; `None` omite
el filtro. El caso `diaria` admite además variable y tipo. No se filtran
negativos, eliminan duplicados, reparan ausencias ni imputan períodos.
Se valida **toda** la entrada antes de filtrar. Spark usa el contrato vigente
de diez columnas; Mongo requiere esas mismas magnitudes, Decimal128 o enteros
exactos y Date BSON. Double se rechaza por falta de una conversión decimal
acordada. Los strings y la naturaleza deben tener sus tipos originales.

| Caso | Semántica común | Salida y orden |
|---|---|---|
| `sensores` | COUNT(*) por sensor, todas las filas seleccionadas | sensor_id, cantidad_lecturas; cantidad DESC, sensor ASC |
| `diaria` | Día calendario UTC × zona × tipo_sensor × variable × unidad × fuente × sintetico; cada lectura pesa igual | período y seis dimensiones, cantidad, promedio, mínimo, máximo; período y dimensiones ASC |

Se reutilizan S01 y S03 de Javier. También hay una formulación Spark SQL
independiente del caso diario, contrastada contra DataFrames en pruebas.
No se compara S01 con Mongo Q01, que devuelve documentos individuales.
No se comparan medias de unidades, fuentes o naturalezas distintas. Mongo usa
collation `simple`, correspondiente a la comparación binaria de strings Spark.
BSON Date solo tiene milisegundos: cada límite submilisegundo se eleva al
siguiente milisegundo, preservando matemáticamente el intervalo para ese dominio.

El promedio Spark decimal(22,10) redondea HALF_UP. Mongo calcula AVG Decimal128;
el cliente normaliza ese agregado a diez decimales HALF_UP, sin float.
MIN/MAX conservan seis decimales. La coincidencia se **comprueba**, no se
supone: Decimal128 tiene otra precisión interna y una población extrema podría
producir una diferencia de redondeo. Esa ejecución se rechaza como resultado
distinto. Nulos/valores no numéricos no pueden ser ignorados silenciosamente
por `$avg`, porque el barrido de validación previo los rechaza.

## Instantáneas y huellas

`python -m benchmarks.snapshot` extrae mediante cursor de lotes 2000 a un
directorio nuevo fuera de Git. Es una facilidad experimental de lectura; no
publica curated ni hace el trabajo de ingestión/limpieza de Edward. Conserva
los diez campos y mapea IDs cadena/ObjectId al espacio de nombres propuesto
en spark/README.md. Otros tipos BSON fallan. Un entero de medición se convierte
exactamente a decimal; nunca se convierte double a una falsa precisión exacta.

El manifiesto registra SHA-256 del JSONL sin comprimir, tamaño en bytes,
fuentes, variables, naturaleza, intervalo, recursos y conteo. Una segunda
lectura de Mongo debe tener la misma huella. La extracción **no es una
transacción**: dos barridos iguales son una comprobación práctica; coordinar
una fuente sin escritores para la defensa. No se garantiza aislamiento frente
a escrituras adversas concurrentes. Un fallo conserva archivos parciales sin
manifiesto VERIFICADO y exige otro directorio.

La huella de población incluye nueve campos: todos salvo `lectura_id`, pues
los IDs internos difieren entre motores y no intervienen en estos dos casos.
Se ordenan los nombres, se serializan valores decimales como texto de seis
decimales y timestamps UTC con seis microsegundos. Para cada fila se calcula
SHA-256 y se suman sus cuatro bloques de 64 bits, más COUNT(*). Las sumas
permiten ver duplicados y son independientes de orden/particiones. Spark hace
el cálculo distribuido con agregados decimal(38,0) y devuelve **un escalar**;
Mongo/Python recorre un cursor sin guardar las filas. Para volúmenes que
superasen la capacidad de esas sumas debe ampliarse el contrato, no permitir
overflow. No se presenta esta huella como una prueba sin colisiones.

La misma construcción verifica todas las columnas de los resultados, con
decimal de escala 10/6 y timestamps UTC. Solo comparar si coinciden snapshot,
huella de población, filtros y huella de resultados. Un mismo snapshot_id
con contenido diferente produce `NO_COMPARABLE`. Resultados diferentes sobre
una misma población producen `RESULTADOS_DISTINTOS`. El comparador devuelve
código 2 y no genera un ranking engañoso.

## Fases y reloj

Todos los tiempos usan `time.perf_counter()`. No se mide `show()` ni se recoge
la población completa en Python. El arranque JVM queda fuera; los recursos y
versiones se registran. Se crean rutas nuevas por repetición y se conserva el
plan fuera del cronómetro.

Spark materializa entrada y salida mediante MEMORY_AND_DISK y acciones count,
para impedir que la evaluación perezosa o el pruning de columnas omitan AVG,
MIN o MAX. La materialización de la caché conserva todas las columnas.

1. `lectura_validacion`: lectura, parseo, validación completa y caché de entrada.
2. `procesamiento`: llamada a S01/S03 (incluida su validación sobre caché),
   agregado, ordenamiento y caché completa del resultado.
3. `escritura`: resultado a JSONL distribuido, sin límite de filas.
4. `total`: suma de esas fases. Huellas posteriores y explain quedan fuera.

Mongo mide conjuntamente apertura/agregación/agotamiento del cursor, red,
normalización decimal, huella y escritura JSONL del cliente. Las tres fases
individuales son **NULL**, no ceros ficticios. La validación completa de
población, inspección de índices y explain quedan fuera; se vuelve a comprobar
la población después de todas las repeticiones. No se separa un supuesto
«tiempo de lectura» de la agregación del servidor.

Los totales describen **pipelines distintos** (archivo→Spark→archivos frente
a colección→Mongo→archivo). El coste de validación/caché Spark y huella cliente
Mongo difiere; no son tiempos puros de motor. La equivalencia de resultados
permite comparar la operación, pero no atribuir causalmente toda diferencia
al motor. No calcular speedup entre fases incompatibles ni mezclar esos tiempos
con transferencias HDFS. Esas limitaciones acompañan las cifras publicadas.

## Variantes y repeticiones

Antes de cronometrar, Spark comprueba resultados iguales con shuffle=8 y
shuffle=2, ambas AQE=false y mismo master, esquema, filtros y algoritmos.
Solo se cambia una variable: menos particiones puede reducir tareas pequeñas
en `local[2]`, aunque también empeorar paralelismo. No implica una mejora general.
Se realizan al menos tres repeticiones de cada variante por caso, alternando
su orden (base/2, 2/base, base/2). Cachés DataFrame liberadas entre mediciones.
La JVM y las cachés del SO/servidor están calientes o no controladas; el ensayo
previo ya calienta datos. No se afirma medir arranque frío. No se vacían cachés
globales ni se modifican índices. Mongo usa los índices existentes y conserva
sus metadatos y el plan queryPlanner, sin crear una variante ficticia.

Cada repetición se conserva individualmente. El resumen calcula mínimo,
mediana, máximo, media y desviación poblacional (segundos); señala n<3 y rechaza
repeticiones duplicadas, cambios de configuración o de huellas en un grupo.
La conclusión sobre la variante se limita al snapshot y recursos medidos.

## Aportes PostgreSQL y Hive

Entregar una lista JSON de registros que aprueben
`benchmarks.contrato_resultados.validar_registro`, con `tecnologia` PostgreSQL
o Hive, caso `sensores`/`diaria`, el MISMO snapshot_id, huellas y filtros
normalizados. Modelo completo: `metricas.json` generado por los runners.
Incluir configuración propia, índices/particiones, plan, tres repeticiones y
alcance exacto de las fases; usar NULL cuando no puedan separarse. `errores` y
`advertencias` son listas; `estado` admite OK/ERROR/BLOQUEADO/NO_COMPARABLE.
OK significa ejecución válida de ese componente; equivalencia cruzada solo la
determina el comparador. No introducir credenciales en ningún campo.

`comparar.py` valida estos aportes sin conectarse ni escribir en esos motores.
Un tiempo `hdfs dfs -put` no es un caso analítico Hive. Datos ausentes permanecen
pendientes y no reciben puntuaciones ni números hipotéticos.

Referencias técnicas: [particiones y caché Spark 4.0.1](https://spark.apache.org/docs/4.0.1/sql-performance-tuning.html)
y [AVG MongoDB](https://www.mongodb.com/docs/manual/reference/operator/aggregation/avg/).
