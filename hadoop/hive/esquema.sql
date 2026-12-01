-- Propuesta de intercambio v1. base y snapshot_id validados por hadoop.hive.
CREATE DATABASE ${hivevar:base};
USE ${hivevar:base};
CREATE EXTERNAL TABLE lecturas (
  lectura_id STRING, sensor_id STRING, zona_id STRING, tipo_sensor STRING,
  variable STRING, valor DECIMAL(18,6), unidad STRING, fecha_utc TIMESTAMP,
  fuente STRING, sintetico BOOLEAN, latitud DECIMAL(9,6), longitud DECIMAL(9,6)
) STORED AS PARQUET
LOCATION '/smartcity/curated/mediciones/${hivevar:snapshot_id}'
TBLPROPERTIES ('external.table.purge'='false');
CREATE EXTERNAL TABLE eventos (
  evento_id STRING, sensor_id STRING, zona_id STRING, categoria STRING,
  severidad STRING, fecha_utc TIMESTAMP, fuente STRING, sintetico BOOLEAN,
  lectura_id STRING
) STORED AS PARQUET
LOCATION '/smartcity/curated/eventos/${hivevar:snapshot_id}'
TBLPROPERTIES ('external.table.purge'='false');
SHOW TABLES;
DESCRIBE FORMATTED lecturas;
DESCRIBE FORMATTED eventos;
SELECT COUNT(*) FROM lecturas;
SELECT COUNT(*) FROM eventos;
