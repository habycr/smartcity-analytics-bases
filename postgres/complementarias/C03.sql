-- C03 | Zonas con más sensores que el promedio (subconsulta).
SELECT nombre_zona, cantidad_sensores
FROM public.vw_resumen_sensores_ubicacion
WHERE cantidad_sensores > (
    SELECT AVG(cantidad_sensores)
    FROM public.vw_resumen_sensores_ubicacion
);
