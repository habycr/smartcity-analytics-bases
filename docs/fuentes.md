# Fuentes y cobertura — Sprint 2 (Edward)

## EPA AQS AirData — fuente primaria del Sprint 1

- https://aqs.epa.gov/aqsweb/airdata/download_files.html
- `hourly_88101_2025.zip` (PM2.5), `hourly_81102_2025.zip` (PM10), `aqs_sites.zip`, `aqs_monitors.zip`.
- Procedencia: EPA, Estados Unidos. Datos de agencia pública federal, consulte condiciones del portal; no atribuir a Costa Rica. Período 2025; leer fechas GMT como UTC. Los ZIP originales no se incluyeron en el ZIP del repositorio y deben medirse en el equipo del usuario.
- Se reutiliza `mongo/carga.py`: catálogo PostgreSQL, ID determinista, Decimal128 y upsert. No crear 1M mediante copias de observaciones. El mínimo Mongo es 500k documentos, Spark debe leer y procesar ≥1M. Se recomienda ≥1M lecturas reales EPA antes del ETL; ideal 500k–1M por variable según cobertura de catálogo. El límite de carga cuenta filas válidas antes del upsert; comprobar conteo único después.
- `procedencia.unidad_original` diferencia condiciones LC y 25 C; la normalización de la etiqueta no es ajuste físico. Conservar negativos de EPA y calificadores en RAW. Las exclusiones analíticas por QA deben justificarse, no se borran negativos automáticamente.

## NOAA NCEI Integrated Surface Database — segunda fuente independiente

- https://www.ncei.noaa.gov/products/land-based-station/integrated-surface-database
- https://www.ncei.noaa.gov/access/search/data-search/global-hourly/
- https://noaa-global-hourly-pds.s3.amazonaws.com/2024/72503014732.csv
- https://noaa-global-hourly-pds.s3.amazonaws.com/2025/72503014732.csv
- Estación LaGuardia, Nueva York, EE. UU. (identificador USAF/WBAN 72503/14732); se verifica el campo STATION y se conservan coordenadas declaradas por el CSV. Zona `NOAA-72503014732`. No asignar a sitios EPA. Datos públicos de NOAA (obras federales de EE. UU. generalmente dominio público; conservar atribución, revisar avisos de terceros y descargo https://www.noaa.gov/disclaimer).
- `DATE`: instante UTC en el formato ISD Global Hourly. `TMP` y `DEW`: décimas de °C y código de calidad; se excluye marcador 9999 y se aceptan códigos 1/5 (política conservadora). Temperatura = valor / 10. Humedad relativa aproximada por Magnus a partir de temperatura y punto de rocío; no es una medición directa. El fichero original queda conservado; archivo, fecha de recuperación, tamaño y hash en manifiesto. El código no afirma que ambos años estén completos.
- No se descargaron estos CSV en el entorno de elaboración del parche. En caso de caída/migración del portal, conseguir los mismos archivos por el acceso oficial y colocarlos en `datos/reales/noaa/2024-72503014732.csv` y `2025-72503014732.csv`; el script usa esos archivos. `--sin-noaa` sirve para desarrollar, no acredita la segunda fuente real.

## Simulación — no sustituye una segunda fuente real

Semilla 506, dos zonas ficticias `SIM-Z001`, `SIM-Z002`, enero de 2024/2025 (30 días por defecto, 720 horas por año). 10 variables por zona/hora: 28.800 lecturas en el escenario por defecto. Fórmulas explícitas en `etl/fuentes.py`. En horas pico incrementa tráfico/congestión/consumo, se reduce velocidad y aumenta tiempo de viaje; las series ambientales son funciones simples y variación pseudoaleatoria. Se crean alertas/eventos e incidentes ilustrativos con intervalos deterministas. Todos llevan `sintetico=true` y fuente SIMULACION SmartCity v1. Las zonas carecen de coordenadas geográficas reales; no se colocan artificialmente en un mapa de ciudades. No se simulan estados de catálogo de equipos reales; actividad debe definirse mediante catálogo o fecha de observación.

El escenario permite comparar meses/días/horas homólogos 2024/2025 y hacer correlación de variables simuladas. No implica causalidad ni datos municipales reales. S09 sobre EPA 2025 no prueba cambios anuales; NOAA y SIM cubren dos años. CO2/movilidad/energía son exclusivamente simulados. Categorías de eventos EPA derivados siguen sintéticas.

## Evidencia a obtener

Medir tamaño original de ZIP/CSV (comprimido y tamaño de miembros ZIP), tamaño RAW lógico, Parquet comprimido y bytes HDFS por archivo sin multiplicar por replicación. Conservar manifiestos y calidad. Registrar los conteos reales de cada variable/fuente/naturaleza y cobertura temporal; una demostración sin NOAA no satisface dos fuentes. Los tamaños originales no pueden inferirse de los nombres de archivo.

## Recepción inicial y verificación Ubuntu — 02/12/2026

Se recibieron los dos ZIP horarios EPA y los dos CSV NOAA en el paquete de fuentes;
se verificaron sus hashes y 114.710.121 bytes totales. No se recibieron
`aqs_sites.zip` ni `aqs_monitors.zip`: se reutiliza el catálogo CSV versionado y
no se afirma haberlo reconstruido desde los originales. La reproducción NOAA/SIM
con archivos recibidos, semilla 506 y 30 días produjo los mismos cuatro RAW,
byte por byte, que Edward. El control de los dos millones EPA entre ZIP, Mongo y
curated Ubuntu también aprobó. Los respaldos Windows se conservaron como referencia.
Los hashes y límites de estas comprobaciones figuran en el informe y su evidencia.

## Recepción complementaria EPA — verificada 02/12/2026

Los originales `aqs_sites (1).zip` y `aqs_monitors (1).zip` se recibieron en Música,
se verificaron por CRC y SHA-256 y se copiaron sin alterarlos a `datos/reales/`
como `aqs_sites.zip` y `aqs_monitors.zip` (fuera de Git).

| Archivo | Bytes ZIP | SHA-256 |
|---|---:|---|
| aqs_sites.zip | 1018314 | 56b322f6a3d5368d055bce53d0988275c0b27fbcced3d57a6ce8f2e2b539e15a |
| aqs_monitors.zip | 6919360 | e8325216d4ec5df462a23c201e6ffa1176b2fce363c9f6b0e3f18ce6ad958525 |

Extracción declarada por EPA: 2026-06-26. Contienen 20.994 sitios y 370.090
monitores. El subconjunto integrado de 1.094 ubicaciones y 1.528 sensores coincide
en IDs (incluidos POC/ceros iniciales), coordenadas y metadatos derivados por el
cargador: cero diferencias, faltantes o duplicados. Son poblaciones de distinto
tamaño, no catálogos incompatibles. No se reemplazaron CSV ni se recargaron datos.

Verificación repetible: `python3 -m cierre.catalogos_epa --salida /ruta/nueva.json`.
El manifiesto de recepción está en `datos/reales/manifiesto_catalogos_epa.json`.
Se revisaron los siete documentos y el auxiliar de `Cierre_Edward_para_Javier.zip`;
sus aclaraciones no exigieron cambios de esquema/carga ni ratifican el contrato.
