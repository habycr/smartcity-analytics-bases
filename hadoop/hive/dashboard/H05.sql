-- Sesión UTC; base elegida por la conexión. Parámetros PyHive sin comillas manuales.
SELECT sensor_id, CAST(fecha_utc AS DATE) AS periodo_utc, fuente, sintetico,
       COUNT(*) AS cantidad_mediciones
FROM lecturas
WHERE (%(desde)s IS NULL OR fecha_utc >= CAST(%(desde)s AS TIMESTAMP))
  AND (%(hasta)s IS NULL OR fecha_utc < CAST(%(hasta)s AS TIMESTAMP))
  AND (%(zona)s IS NULL OR zona_id = %(zona)s)
  AND (%(fuente)s IS NULL OR fuente = %(fuente)s)
  AND (%(naturaleza)s IS NULL
       OR (%(naturaleza)s = 'real' AND sintetico = false)
       OR (%(naturaleza)s = 'sintetico' AND sintetico = true)
       OR (%(naturaleza)s = 'desconocido' AND sintetico IS NULL))
  AND (%(variable)s IS NULL OR variable = %(variable)s)
  AND (%(tipo)s IS NULL OR tipo_sensor = %(tipo)s)
GROUP BY sensor_id, CAST(fecha_utc AS DATE), fuente, sintetico
ORDER BY periodo_utc ASC, sensor_id ASC, fuente ASC, sintetico ASC
LIMIT %(offset)s, %(limit)s
