-- Q07 | Sensores sin actividad registrada (nunca reportaron).
SELECT s.id_sensor,
       s.nombre,
       s.tipo_sensor,
       s.estado
FROM public.sensor AS s
LEFT JOIN public.medicion AS m
    ON s.id_sensor = m.id_sensor
WHERE m.id_medicion IS NULL;
