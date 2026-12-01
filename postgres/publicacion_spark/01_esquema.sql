-- Aplicar únicamente en una base autorizada, con un rol de migración.
BEGIN;
CREATE SCHEMA IF NOT EXISTS dashboard_spark;

CREATE TABLE IF NOT EXISTS dashboard_spark.ejecucion (
    run_id varchar(80) PRIMARY KEY CHECK (run_id ~ '^[A-Za-z0-9][A-Za-z0-9_-]{0,79}$'),
    consulta varchar(3) NOT NULL CHECK (consulta IN ('S01','S03','S04','S05','S06','S09','S10')),
    snapshot_id varchar(160) NOT NULL,
    cantidad bigint NOT NULL CHECK (cantidad >= 0),
    sha256 char(64) NOT NULL CHECK (sha256 ~ '^[a-f0-9]{64}$'),
    manifiesto jsonb NOT NULL CHECK (jsonb_typeof(manifiesto) = 'object'),
    publicado_utc timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dashboard_spark.agregado (
    run_id varchar(80) NOT NULL REFERENCES dashboard_spark.ejecucion (run_id),
    clave_sha256 char(64) NOT NULL CHECK (clave_sha256 ~ '^[a-f0-9]{64}$'),
    datos jsonb NOT NULL CHECK (jsonb_typeof(datos) = 'object'),
    PRIMARY KEY (run_id, clave_sha256)
);
COMMIT;
