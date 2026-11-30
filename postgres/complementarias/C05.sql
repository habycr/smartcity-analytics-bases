-- C05 | Estadísticas diarias (vista materializada).
SELECT *
FROM public.mv_resumen_mediciones_diarias
ORDER BY fecha DESC, id_variable
LIMIT 20;
