BEGIN;
CREATE OR REPLACE VIEW public.vw_resumen_sensores_ubicacion AS
SELECT u.id_ubicacion, u.nombre_zona, u.distrito,
       COUNT(s.id_sensor) AS cantidad_sensores,
       SUM(CASE WHEN s.estado = 'activo' THEN 1 ELSE 0 END)::bigint AS sensores_activos,
       SUM(CASE WHEN s.estado = 'inactivo' THEN 1 ELSE 0 END)::bigint AS sensores_inactivos
FROM public.ubicacion AS u
LEFT JOIN public.sensor AS s ON s.id_ubicacion = u.id_ubicacion
GROUP BY u.id_ubicacion, u.nombre_zona, u.distrito;

CREATE OR REPLACE VIEW public.vw_catalogo_sensores AS
SELECT s.id_sensor, s.nombre AS nombre_sensor, s.tipo_sensor,
       c.nombre_categoria, s.fecha_instalacion, s.estado,
       u.id_ubicacion, u.nombre_zona, u.distrito, u.latitud, u.longitud,
       o.id_organismo, o.nombre AS organismo, o.responsable
FROM public.sensor s
JOIN public.tipo_sensor t USING (tipo_sensor)
JOIN public.categoria_sensor c USING (id_categoria)
JOIN public.ubicacion u USING (id_ubicacion)
JOIN public.organismo_responsable o USING (id_organismo);

CREATE OR REPLACE VIEW public.vw_mediciones_detalle AS
SELECT m.id_medicion, m.id_sensor, s.id_ubicacion, s.tipo_sensor,
       v.nombre_variable AS variable, v.unidad_canonica AS unidad,
       m.valor, m.fecha_utc, m.fuente, u.latitud, u.longitud
FROM public.medicion m
JOIN public.sensor s USING (id_sensor)
JOIN public.ubicacion u USING (id_ubicacion)
JOIN public.variable_medicion v USING (id_variable);

CREATE OR REPLACE VIEW public.vw_actividad_sensores AS
SELECT s.id_sensor, s.nombre AS nombre_sensor, s.id_ubicacion, s.estado,
       COUNT(m.id_medicion) AS cantidad_mediciones,
       MIN(m.fecha_utc) AS primera_medicion, MAX(m.fecha_utc) AS ultima_medicion
FROM public.sensor s LEFT JOIN public.medicion m USING (id_sensor)
GROUP BY s.id_sensor, s.nombre, s.id_ubicacion, s.estado;

-- Clasificacion provisional solo para fuentes conocidas; NULL exige revision.
CREATE OR REPLACE VIEW public.vw_exportacion_hdfs AS
SELECT id_medicion::text AS id_observacion, id_sensor AS sensor_id,
       id_ubicacion AS zona_id, tipo_sensor, variable, valor, unidad,
       fecha_utc, fuente,
       CASE WHEN fuente = 'EPA AQS hourly 2025' THEN false
            WHEN fuente = 'DEMO - generado por 02_seed.sql' THEN true
            ELSE NULL::boolean END AS sintetico,
       latitud, longitud
FROM public.vw_mediciones_detalle;
COMMIT;
