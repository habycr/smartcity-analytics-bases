BEGIN;
CREATE MATERIALIZED VIEW IF NOT EXISTS public.mv_indicadores_diarios AS
SELECT (fecha_utc AT TIME ZONE 'UTC')::date AS dia_utc,
       zona_id, variable, unidad, fuente, sintetico,
       COUNT(*) AS cantidad_mediciones, AVG(valor) AS promedio,
       MIN(valor) AS minimo, MAX(valor) AS maximo
FROM public.vw_exportacion_hdfs
GROUP BY 1,2,3,4,5,6;
CREATE UNIQUE INDEX IF NOT EXISTS uq_mv_indicadores_diarios
ON public.mv_indicadores_diarios (dia_utc,zona_id,variable,unidad,fuente,sintetico) NULLS NOT DISTINCT;
COMMIT;
-- Actualizacion manual tras carga: REFRESH MATERIALIZED VIEW CONCURRENTLY public.mv_indicadores_diarios;
