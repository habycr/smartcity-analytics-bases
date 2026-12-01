-- Sesión UTC; base elegida por la conexión. Parámetros PyHive sin comillas manuales.
WITH conteos AS (
SELECT sensor_id, COUNT(*) AS cantidad_mediciones,
       COUNT(DISTINCT fuente) AS cantidad_fuentes,
       SUM(CASE WHEN sintetico THEN 1 ELSE 0 END) AS cantidad_sinteticas,
       SUM(CASE WHEN NOT sintetico THEN 1 ELSE 0 END) AS cantidad_observadas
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
GROUP BY sensor_id
), ganador AS (
SELECT sensor_id, cantidad_mediciones, cantidad_fuentes, cantidad_sinteticas, cantidad_observadas,
       ROW_NUMBER() OVER (ORDER BY cantidad_mediciones DESC, sensor_id ASC) AS posicion
FROM conteos
)
SELECT sensor_id, cantidad_mediciones, cantidad_fuentes, cantidad_sinteticas, cantidad_observadas
FROM ganador
WHERE posicion = 1
ORDER BY cantidad_mediciones DESC, sensor_id ASC
LIMIT %(offset)s, %(limit)s
