-- Q08 | Ranking de zonas monitoreadas por número de sensores.
SELECT u.nombre_zona,
       COUNT(s.id_sensor) AS cantidad_sensores
FROM public.ubicacion u
INNER JOIN public.sensor s
    ON u.id_ubicacion = s.id_ubicacion
GROUP BY u.id_ubicacion, u.nombre_zona
ORDER BY cantidad_sensores DESC;
