-- C02 | Sensores activos por tipo (CTE).
WITH activos AS (
    SELECT *
    FROM public.sensor
    WHERE estado = 'activo'
)
SELECT tipo_sensor, COUNT(*) AS cantidad
FROM activos
GROUP BY tipo_sensor;
