\set ON_ERROR_STOP on
BEGIN;
CREATE SCHEMA cierre_particiones;
CREATE TABLE cierre_particiones.medicion_historica (
    id_medicion bigint NOT NULL,
    id_sensor varchar(64) NOT NULL REFERENCES public.sensor(id_sensor),
    id_variable bigint NOT NULL REFERENCES public.variable_medicion(id_variable),
    fecha_utc timestamptz NOT NULL,
    valor numeric(18,6) NOT NULL,
    fuente varchar(180) NOT NULL,
    PRIMARY KEY(fecha_utc,id_medicion)
) PARTITION BY RANGE(fecha_utc);
CREATE TABLE cierre_particiones.medicion_2025_01 PARTITION OF cierre_particiones.medicion_historica
FOR VALUES FROM ('2025-01-01 00:00:00+00') TO ('2025-02-01 00:00:00+00');
CREATE TABLE cierre_particiones.medicion_2025_02 PARTITION OF cierre_particiones.medicion_historica
FOR VALUES FROM ('2025-02-01 00:00:00+00') TO ('2025-03-01 00:00:00+00');
CREATE TABLE cierre_particiones.medicion_otras PARTITION OF cierre_particiones.medicion_historica DEFAULT;
INSERT INTO cierre_particiones.medicion_historica
(SELECT id_medicion,id_sensor,id_variable,fecha_utc,valor,fuente FROM public.medicion
 WHERE fecha_utc>='2025-01-01 00:00:00+00' AND fecha_utc<'2025-02-01 00:00:00+00'
 ORDER BY fecha_utc,id_medicion LIMIT 50000)
UNION ALL
(SELECT id_medicion,id_sensor,id_variable,fecha_utc,valor,fuente FROM public.medicion
 WHERE fecha_utc>='2025-02-01 00:00:00+00' AND fecha_utc<'2025-03-01 00:00:00+00'
 ORDER BY fecha_utc,id_medicion LIMIT 50000);
ANALYZE cierre_particiones.medicion_historica;
DO $$ BEGIN
IF (SELECT count(*) FROM cierre_particiones.medicion_historica)<>100000 THEN
RAISE EXCEPTION 'Particiones no contienen 100.000 observaciones reales'; END IF;
IF (SELECT count(*) FROM cierre_particiones.medicion_2025_01)<>50000 OR
   (SELECT count(*) FROM cierre_particiones.medicion_2025_02)<>50000 THEN
RAISE EXCEPTION 'Se requieren 50.000 registros en cada partición mensual'; END IF;
IF EXISTS ((SELECT * FROM cierre_particiones.medicion_historica) EXCEPT
 (SELECT id_medicion,id_sensor,id_variable,fecha_utc,valor,fuente FROM public.medicion)) THEN
RAISE EXCEPTION 'Contenido de particiones distinto del origen'; END IF;
END $$;
COMMIT;
SELECT tableoid::regclass,count(*) FROM cierre_particiones.medicion_historica GROUP BY 1 ORDER BY 1;
EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) SELECT count(*) FROM cierre_particiones.medicion_historica
WHERE fecha_utc>='2025-01-01 00:00:00+00' AND fecha_utc<'2025-02-01 00:00:00+00';
