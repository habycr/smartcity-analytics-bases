-- Q08 | Ranking de zonas monitoreadas.
SELECT id_ubicacion,
       nombre_zona,
       cantidad_sensores
FROM public.vw_resumen_sensores_ubicacion
WHERE cantidad_sensores > 0
ORDER BY cantidad_sensores DESC, id_ubicacion;
