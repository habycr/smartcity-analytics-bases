-- Q10 | Consulta mediante una funcion almacenada.
SELECT *
FROM public.fn_actividad_sensores(
    NULL,
    '2025-01-01 00:00:00+00',
    '2026-01-01 00:00:00+00'
)
ORDER BY cantidad_mediciones DESC, id_sensor
LIMIT 20;
