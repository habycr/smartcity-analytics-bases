-- Sesión UTC; base elegida por la conexión. Parámetros PyHive sin comillas manuales.
SELECT unidad, fuente, sintetico, COUNT(*) AS cantidad_mediciones,
       AVG(valor) AS temperatura_promedio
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
  AND variable = 'temperatura'
GROUP BY unidad, fuente, sintetico
ORDER BY unidad ASC, fuente ASC, sintetico ASC
LIMIT %(offset)s, %(limit)s
