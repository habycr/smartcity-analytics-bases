-- Q01 | Sensores por tipo.
SELECT tipo_sensor,
       COUNT(*) AS cantidad_sensores
FROM public.sensor
GROUP BY tipo_sensor;
