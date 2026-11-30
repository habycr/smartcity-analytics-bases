-- Q02 | Sensores por ubicación.
SELECT u.id_ubicacion,
       u.nombre_zona,
       COUNT(s.id_sensor) AS cantidad_sensores
FROM public.ubicacion AS u
LEFT JOIN public.sensor AS s
    ON u.id_ubicacion = s.id_ubicacion
GROUP BY u.id_ubicacion, u.nombre_zona;
