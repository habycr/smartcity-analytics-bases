-- C01 | Total de sensores activos e inactivos.
SELECT SUM(sensores_activos) AS total_activos,
       SUM(sensores_inactivos) AS total_inactivos
FROM public.vw_resumen_sensores_ubicacion;
