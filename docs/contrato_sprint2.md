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
| lectura_id | string o null | referencia en eventos, puede estar fuera del snapshot |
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

- Raw: `/smartcity/raw/fuentes/<id>` (Mongo, fuente complementaria, CSV PG cada uno con su ID).
- Curated: `/smartcity/curated/mediciones/<snapshot>` y `/smartcity/curated/eventos/<snapshot>`; además `alertas` e `incidentes` con mismo patrón.
- HDFS manifiesto final: `/smartcity/metadata/<snapshot>/manifiesto.json`.
- Local: `<salida>/curated/{lecturas,eventos,alertas,incidentes}`, `rechazos`, `duplicados`, `calidad.json`.
- Salida de consultas: `<runs>/<run_id>/parquet`, `jsonl`, `manifiesto.json`. `aprobados.json` solo referencia resultados revisados del mismo snapshot.
