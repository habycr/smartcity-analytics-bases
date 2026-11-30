-- Q09 | Ubicaciones con sensores inactivos.
SELECT *
FROM public.vw_resumen_sensores_ubicacion
WHERE sensores_inactivos > 0;
