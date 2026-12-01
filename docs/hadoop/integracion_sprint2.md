# Contrato e integración del Sprint 2

**Propuesta de integración v1**, implementada y probada localmente; pendiente de
acuerdo explícito con Edward y Dylan. No modifica `docs/contrato_mongo.md`,
`docs/postgres/contrato_datos.md` ni el contrato Spark. No sustituye el ETL común.

## Intercambio esperado de Edward

Una línea JSON por entidad, UTF-8, sin cabecera; archivos lecturas/eventos
separados. JSON estricto sin claves repetidas/NaN/Infinity. Cada fila debe venir
clasificada por fuente y naturaleza. El adaptador preserva RAW antes de validar.
Los nombres/semántica siguen los contratos existentes:

| Campo lecturas | Intercambio | CURATED / Hive |
|---|---|---|
| lectura_id | string estable, con namespace del origen | STRING |
| sensor_id, zona_id | strings exactos; conservar ceros iniciales | STRING |
| tipo_sensor, variable, unidad, fuente | strings no vacíos | STRING |
| valor | texto decimal sin exponente, hasta 12 enteros y 6 decimales | DECIMAL(18,6) |
| fecha_utc | ISO con Z, precisión máxima microsegundos | Parquet timestamp(us, UTC) / TIMESTAMP UTC |
| sintetico | booleano JSON obligatorio | BOOLEAN |
| latitud, longitud | texto decimal o null/ausente; rangos ±90/±180 | DECIMAL(9,6), nullable |

Eventos: `evento_id`, `sensor_id`, `zona_id`, `categoria`, `severidad`,
`fecha_utc`, `fuente`, `sintetico`; `lectura_id` opcional, con el mismo namespace
si refiere a una lectura. Los textos obligatorios son no vacíos; opcionales
pueden estar ausentes/null. Campos adicionales del origen quedan en RAW y no se
proyectan a CURATED. No se inventan coordenadas ni catálogos de zonas/sensores.

Se rechazan floats, exponentes, desbordamiento, más de seis decimales, fechas
sin UTC explícito y nulos requeridos. No se redondea, interpola, deduplica ni
reclasifica silenciosamente. Un rechazo conserva RAW y causa manifiesto FALLIDO;
no se publica el subconjunto válido como si fuera la población completa.

Duplicados de ID: error. Clave natural lecturas: sensor/zona/tipo/variable/unidad/
instante/fuente/naturaleza; eventos: sensor/zona/categoría/severidad/instante/fuente/
naturaleza. Repeticiones naturales se cuentan y bloquean por defecto. Solo
`--permitir-repeticiones-naturales` admite todas, dejando la decisión explícita.
SQLite auxiliar guarda esas claves en disco; no se acumula el dataset en listas.
Arrow escribe lotes de 4096 y Parquet Snappy versión 1.0 compatible con Hive.

## Identificadores por motor

- Mongo `_id` string: `mongo:<base>.<coleccion>:string:<id>`; ObjectId:
  `mongo:<base>.<coleccion>:objectid:<hex>`. Los tipos distintos no se confunden.
  BSON Decimal128 pasa a texto decimal exacto; BSON Date a UTC. BSON double se
  rechaza. RAW conserva Extended JSON, incluido `_id` original.
- PostgreSQL `id_observacion` BIGINT de `public.vw_exportacion_hdfs`:
  `postgres:public.medicion:bigint:<entero decimal con signo si corresponde>`.
  psycopg entrega int y CSV entrega texto: ambos se validan sin pasar por float.
  No se presupone que IDs de motores diferentes identifiquen la misma medición.
- Intercambio canónico: Edward debe proporcionar `lectura_id` estable y no
  reutilizar IDs entre fuentes. No se reconstruye identidad a partir del orden.

La vista PostgreSQL exige exactamente las doce columnas del contrato, comenzando
con `id_observacion`. `NULL` de coordenadas en CSV COPY se representa por campo
vacío. Naturaleza vacía/NULL permanece desconocida y se rechaza en CURATED; no
se deduce a partir del nombre de fuente. RAW del adaptador PG es JSON canónico
de las filas recibidas; en CSV se guarda además SHA-256 del CSV de entrada,
pero ese RAW no es una copia byte a byte del CSV original. Conservar también
el archivo fuente como evidencia externa si se necesita esa trazabilidad.

## Snapshots y consumo

El manifiesto `smartcity.hadoop.entrada.v1` contiene versión, snapshot_id, origen,
estado, conteos, fuentes, variables, naturaleza, rechazos, duplicados, tamaños y
SHA-256 RAW/Parquet. La carga revalida hashes, esquema, nulos y conteos antes de
copiar. Reserva `/smartcity/metadata/<id>` atómicamente y rechaza sobrescrituras.
Solo publica el manifiesto HDFS después de completar los cuatro archivos. Una
publicación interrumpida no se elimina ni se considera completa.

Spark recibe el Parquet de `/smartcity/curated/mediciones/<id>/datos.parquet`,
con los diez campos existentes y dos coordenadas adicionales compatibles con
su lector. `hadoop/probar_spark.py` usa el lector, validador y S01 existentes sin
alterarlos; cuenta toda la población y compara agregados con el control Arrow.
Solo los agregados acotados (máximo 10 000 sensores) pasan al driver; el dataset
completo se procesa con PySpark real. Este test no ejecuta las demás consultas
Spark ni reemplaza el benchmark de un millón de Javier.

| Responsable | Acuerdo pendiente / entrega |
|---|---|
| Edward | Congelar fuentes durante exportación Mongo; manifestar IDs, UTC, decimales, naturaleza; aportar fuente real de temperatura/eventos si se requiere |
| Dylan | Aceptar rutas/versionado del contrato y operación de HDFS/Hive; decidir si se requiere YARN/Tez o hosts físicos |
| Javier | Confirmar acceso de clientes Spark a DataNodes en el despliegue final; conservar benchmark/contrato Spark propios |
| Fabio | Consumir TSV o JDBC, confirmar esquema de visualización y mostrar naturaleza/fuente/unidad; dashboard fuera de esta entrega |

La población disponible se copia sin concatenar bases ni regenerar eventos:
Mongo integración aporta 500 000 lecturas etiquetadas EPA AQS hourly 2025
(`pm25`/`pm10`) y 10 eventos DEMO; PG de prueba aporta 100 lecturas DEMO, no una
segunda fuente real. El origen EPA no se vuelve a cotejar aquí contra sus ZIP
originales. No se descargan fuentes masivas ni se accede a Azure. La ausencia
de temperatura real y de eventos observados permanece como límite de cobertura.
