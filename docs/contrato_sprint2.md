# Contrato Sprint 2 — propuesta Edward para revisión Dylan/Javier/Fabio

## RAW y trazabilidad

Cada snapshot en `datos/generados/<id>/raw` o `/smartcity/raw/fuentes/<id>` tiene `lecturas.jsonl`, `eventos.jsonl`, `alertas.jsonl`, `incidentes.jsonl` y `manifiesto.json`. Una línea por objeto UTF-8; el manifiesto contiene estado, conteos, bytes y SHA-256 por archivo. Se conserva el documento Mongo completo como Extended JSON canónico en `bson_original`, además del sobre normalizado que Spark lee. Para las fuentes externas se conserva archivo NOAA original con hash y metadatos de generación. No guardar credenciales o datos masivos en Git.

| Campo | RAW | Curated / regla |
|---|---|---|
| registro_id | string, estable | lectura_id / evento_id / alerta_id / incidente_id, según colección |
| sensor_id | string | mismo `id_sensor` del Sprint 1 para EPA, namespace independiente NOAA/SIM |
| zona_id | string | mismo `id_ubicacion` EPA; no equiparar una zona NOAA con una EPA por nombre |
| tipo_sensor | string | requerido en lecturas |
| variable | string | minúsculas del contrato, sin inferir variable a partir de unidad |
| valor, umbral | decimal como texto | DECIMAL(18,6); umbral aplica a alertas |
| unidad | string | símbolo canónico; condiciones originales se conservan en `unidad_original` |
| fecha_utc | ISO 8601 Z, hasta 6 decimales | TIMESTAMP LTZ, sesión UTC |
| fuente | string | procedencia original |
| sintetico | booleano nativo | obligatorio; no imputar realidad |
| latitud, longitud | decimal como texto o null | DECIMAL(9,6), par válido o ambos null |
| categoria, severidad | string | eventos; categorías conservadas tal como se recibieron |
| lectura_id | string o null | referencia nullable en eventos; cierre Ubuntu exige pertenencia al snapshot |
| evento_ref | string o null | referencia de alertas a evento |
| estado | string | estado de alerta (pendiente, atendida, descartada) |
| descripcion | string | requerida en incidentes |

`lecturas` contiene los diez campos exactos de `spark/contrato.py`, con `latitud`, `longitud` y `unidad_original` adicionales. `eventos` contiene los nueve campos del esquema Hive Dylan más coordenadas opcionales. Los lectores que proyectan solamente el esquema original siguen funcionando. Las otras dos colecciones tienen Parquet separado. No transformar un incidente/alerta en evento para sumar más filas.

La identidad Mongo distingue String, ObjectId e Integer; se añade prefijo de colección. Usar un solo origen Mongo por snapshot. El ID original y BSON quedan en RAW. La identidad de una observación física combina sensor, zona, variable, instante UTC, fuente, naturaleza y unidades. No se concatena una exportación de mediciones PostgreSQL con Mongo porque ambas pueden contener el mismo EPA. CSV PostgreSQL constituye otro snapshot y se puede usar como control independiente. El catálogo relacional de ubicaciones proporciona coordenadas EPA por `id_ubicacion`; no modifica IDs.

## Variables adicionales y significado

`vehiculos` = conteo en intervalo de una hora; `velocidad` = km/h; `congestion` = porcentaje ilustrativo de utilización, no índice oficial; `tiempo_viaje` = minutos de una duración simulada de viaje por zona/hora; `energia_intervalo` = kWh incrementales por hora, no kW; `temperatura` = °C; `humedad` = %; `co2` = ppm; `pm25`/`pm10` = µg/m³. El escenario comparte zona y hora dentro de SIM, pero no se correlaciona arbitrariamente con NOAA/EPA. No interpretar la cantidad de filas como vehículos únicos.

## Salidas

S02: zona_id, latitud, longitud, fuente, sintetico, cantidad_eventos. Coordenadas ausentes conservan grupo por zona sin punto de mapa.

S08: categoria, severidad, fuente, sintetico, cantidad_eventos, cantidad_zonas. GROUP BY de eventos; no K-means. Las categorías no se normalizan automáticamente entre fuentes; esto evita confundir taxonomías no acordadas. Ambas aceptan filtros de zona, fuente, naturaleza y período UTC [desde,hasta). Se publican con `spark.exportar` y contrato `smartcity.spark.salidas.v1`. El dashboard lee únicamente publicaciones COMPLETADO que aprueba el ejecutor. S10 puede consolidar S02 y S08 junto al resto del mismo snapshot.

## Rutas

- RAW JSONL: `/smartcity/raw/fuentes/<id>` (Mongo y fuente complementaria con IDs independientes). CSV PostgreSQL: `/smartcity/raw/sensores/<id>/sensores.csv` y `/smartcity/raw/mediciones/<id>/mediciones.csv`, según el contrato existente de Dylan, con manifiesto propio en metadata.
- Curated: `/smartcity/curated/mediciones/<snapshot>` y `/smartcity/curated/eventos/<snapshot>`; además `alertas` e `incidentes` con mismo patrón.
- HDFS manifiesto final: `/smartcity/metadata/<snapshot>/manifiesto.json`.
- Local: `<salida>/curated/{lecturas,eventos,alertas,incidentes}`, `rechazos`, `duplicados`, `calidad.json`.
- Salida de consultas: `<runs>/<run_id>/parquet`, `jsonl`, `manifiesto.json`. `aprobados.json` solo referencia resultados revisados del mismo snapshot.

## Revisión de integración Ubuntu — Javier, 02/12/2026

Este documento sigue siendo una **propuesta de integración**, no una ratificación
general del equipo. Fabio autorizó los cambios funcionales concretos de sus
archivos; esa autorización no aprueba por sí sola todo el contrato de datos.

El cierre conserva rechazos/duplicados y falla antes de publicar si un evento
referencia una lectura fuera del snapshot. La conciliación adicional verifica
alertas con `evento_ref` no nulo mediante anti-join contra eventos. Los campos
opcionales nulos conservan su significado; no se inventan relaciones ni coordenadas.
Las consultas S02/S08 rechazan IDs de evento repetidos antes de filtrar, porque
reciben curated validado: no implementan otra política de limpieza silenciosa.

El prefijo Mongo distingue colección y tipo de ID, pero no incluye el nombre de
la base. Por ello cada snapshot admite un solo origen Mongo, registrado en su
manifiesto. El cambio de `smartcity_defensa` del respaldo a `smartcity_final_v1`
restaurado no reescribe IDs originales. No concatenar dos bases con IDs iguales.
Las representaciones `Decimal(18,6)` usan hasta doce enteros y seis decimales;
RAW exige texto decimal sin exponente ni más escala, y cuarentena si no cumple.
El cast no se usa para redondear valores de lectura. Las coordenadas NOAA se
redondean explícitamente a seis decimales en el generador y conservan su fuente.

### Identidad de exportación PostgreSQL

La carga privada EPA reutiliza `postgres.carga.stable_measurement_id`: BLAKE2b
con digest de ocho bytes de `EPA-AQS|sensor|parameter|instant.isoformat()`,
mapeado al intervalo BIGINT negativo. La PK detecta colisiones; no se convierte
el identificador a float. La vista lo exporta como `id_observacion` textual;
`sensor_id` y `zona_id` conservan los IDs compartidos del catálogo. Este ID SQL
no reemplaza `lectura_id` Mongo. La equivalencia entre observaciones se comprueba
por sus atributos y mapeo explícito, nunca concatenando las dos poblaciones EPA.
