# Propuesta de contrato de salidas Spark v1

Javier → Fabio. **Propuesta de integración, pendiente de revisión/aprobación del
equipo**. No sustituye `docs/contrato_sprint2.md` ni crea tablas/colecciones
finales. Implementación: `spark/publicacion.py`, CLI `spark/exportar.py`.
Entrada vigente: propuesta de diez campos en `spark/README.md`.

## Unidad de publicación

Cada llamada genera exclusivamente `SALIDA/run_id/`, que contiene:

```text
manifiesto.json
parquet/part-*.parquet
jsonl/part-*.json
```

Los directorios Spark incluyen además `_SUCCESS` y posibles checksums locales.
No asumir un único archivo ni cargar todos los resultados en RAM. Las
escrituras son distribuidas; no hay pandas, collect masivo ni coalesce(1).
El resultado se materializa **una vez en Parquet**. JSONL se produce desde ese
Parquet, conservando el mismo resultado aunque la consulta sea costosa.

`run_id`: 1–80 letras ASCII/dígitos/guiones/guiones bajos; debe empezar por
letra/dígito. Directorio reservado con mkdir exclusivo: repetir un ID, incluso
con otra consulta o snapshot, da error y no modifica lo publicado. Para repetir
un experimento usar otro ID. No existe sobrescritura automática ni limpieza.
La salida es un directorio local, sin `..`, `.git`, URIs ni enlaces simbólicos;
HDFS/S3 y almacenamiento definitivo deberán coordinarse por separado.

Estados: `EN_PROCESO` → `COMPLETADO`; si falla una escritura, `FALLIDO` con
solo clase de error. El manifiesto se reemplaza atómicamente dentro del run
propio. Fabio debe consumir **únicamente COMPLETADO**. Un run fallido conserva
sus archivos para diagnóstico y tampoco se reutiliza. No confundir reserva
local/rename de manifiesto con una transacción distribuida o publicación en BD.

## Manifiesto

| Campo | Significado |
|---|---|
| version_contrato | `smartcity.spark.salidas.v1` |
| run_id, consulta | Identidad de ejecución y S01/S03/S04/S06/S07/S09 |
| motor, version_motor | Apache Spark y versión efectiva |
| fecha_ejecucion_utc | Fecha de publicación UTC ISO, diferente del período analizado |
| snapshot_id | Referencia explícita del ejecutor a la población de entrada |
| snapshot_verificacion | Aclara que el ID proporcionado no certifica por sí mismo su contenido |
| parametros | Valores efectivos específicos, incluidos defaults en CLI |
| filtros | Selección aplicada; `null` omite ese filtro |
| esquema_salida | StructType JSON de TODAS las columnas nativas, con precisión/escala/nullabilidad |
| cantidad_resultados | Filas materializadas; cero es válido |
| ruta_resultados | Rutas relativas fijas `parquet` y `jsonl` |
| formato, estado | Ambos formatos y estado de publicación |
| metodo_analitico | Descripción del método de la consulta |
| representacion_jsonl | Reglas de decimal, timestamp y null |
| orden_archivos | Aviso de que la concatenación de particiones no garantiza orden |

No se copian variables de entorno, argumentos de conexión ni contenido de
errores del driver. Los únicos parámetros/filtros permitidos son analíticos,
aplicables a cada consulta. El ejecutor debe pasar IDs y valores sin secretos.
El manifiesto no inventa una unidad, fuente o variable global para S01 ni
elimina las dimensiones nativas necesarias para interpretar otros resultados.

La CLI comparte parser/validación/despacho con `spark.cli` y conserva sus
reglas. S01 sigue siendo el default. El exportador no acepta `--limite`: siempre
exporta todo el resultado. No altera firmas ni algoritmos de las seis consultas.

## Tipos y serialización

Parquet conserva DecimalType(p,s), TimestampType LTZ, strings, booleans,
long/int y double nativos. Spark al leer Parquet puede relajar nullable a true;
los nombres/tipos/precisión/escala se verifican contra el manifiesto. El esquema
original conserva la nullabilidad declarada por la consulta.

JSONL UTF-8: un objeto por línea. Decimal es **texto exacto**, con su escala
de salida (por ejemplo `"2.0000000000"`); nunca número JSON convertido por float.
Timestamp es texto UTC `YYYY-MM-DDTHH:mm:ss.ffffffZ`. Todos los campos se
escriben, incluidos NULL como `null` explícito. Boolean e int/long son nativos
JSON. Pearson, Z y desviación son double por definición del algoritmo, no
decimales exactos ni porcentajes implícitos. JavaScript debe tratar long grandes
con una biblioteca que preserve enteros si apareciesen >2^53; el manifiesto
identifica su tipo, no autoriza convertirlos silenciosamente.

`leer_publicacion` recibe sesión UTC, verifica manifiesto COMPLETADO, rutas,
run_id, esquema Parquet y conteo. Para JSONL usa esquema explícito y valida
representaciones antes de cast: rechaza exceso de precisión, fechas imposibles
y timestamps sin UTC, en lugar de redondear o reparar. No usar inferencia JSON
para valores decimales ni fechas. No es un sistema de autenticación ni un
verificador criptográfico de archivos de salida modificados externamente;
proteger el directorio publicado y conservar el manifiesto del snapshot.

## Salidas nativas y lectura analítica

Definición completa de columnas, tipos y fórmulas:
[analisis_spark.md](analisis_spark.md). Se conserva el esquema completo, incluidas
cobertura/estados. No aplanar selectivamente estas columnas antes de acordarlo.

| Consulta | Granularidad/identidad | Métricas y uso | NULL y límites |
|---|---|---|---|
| S01 | sensor_id | cantidad_lecturas long, conteo de filas | no mide bytes ni calidad; combina dimensiones según filtros |
| S03 | período UTC × zona/tipo/variable/unidad/fuente/sintetico | cantidad; media dec(22,10), min/max dec(18,6) | solo períodos observados; ausencia de fila no es cero |
| S04 | zona/fuente/sintetico, variables X/Y y unidades/tipos separados | Pearson double, cantidad_pares, cobertura por lado, estado | r NULL si variable ausente/constante/insuficiente/sin pares; no causalidad |
| S06 | serie de S03 y período | variación absoluta/porcentual, media móvil, ventana y cobertura | primer período, huecos o ventana incompleta dan NULL; base cero sin porcentaje |
| S07 | cada lectura original y grupo por sensor + dimensiones | n, media, desviación muestral, Z, es_anomalia, umbral, estado | constante/insuficiente sin Z ni clasificación; NULL no equivale a falso |
| S09 | mes y perfil horario opcional, serie, dos años | medias de celdas comunes, variación, conteos y cobertura | faltan años/celdas → NULL; parcial no representa todo el año; base cero sin porcentaje |

S03/S06 mezclan filas solo dentro de la misma serie; S04 admite unidades
distintas **entre** X/Y y exige coherencia dentro de cada lado. S07 separa
sensores. S09 empareja mes/día/hora UTC homólogos y pesa igual cada celda,
sin trasladar el 29 de febrero. Duplicados conservan peso: la publicación no
deduplica ni corrige calidad. Las condiciones LC y 25 C de EPA siguen siendo
diferentes aunque la etiqueta de unidad sea µg/m³.

Las salidas retienen `fuente`/`sintetico` cuando la consulta las contiene. Para
S01 usar filtros y manifiesto de snapshot para interpretar la población; no
añadir un falso único origen/unidad al conteo. No usar estos resultados como
KPIs de temperatura, CO₂, movilidad o energía si sus variables no están presentes.
