-- Sesión UTC; base elegida por la conexión. Parámetros PyHive sin comillas manuales.
SELECT zona_id, fuente, sintetico, COUNT(*) AS cantidad_eventos
FROM eventos
WHERE (%(desde)s IS NULL OR fecha_utc >= CAST(%(desde)s AS TIMESTAMP))
  AND (%(hasta)s IS NULL OR fecha_utc < CAST(%(hasta)s AS TIMESTAMP))
  AND (%(zona)s IS NULL OR zona_id = %(zona)s)
  AND (%(fuente)s IS NULL OR fuente = %(fuente)s)
  AND (%(naturaleza)s IS NULL
       OR (%(naturaleza)s = 'real' AND sintetico = false)
       OR (%(naturaleza)s = 'sintetico' AND sintetico = true)
       OR (%(naturaleza)s = 'desconocido' AND sintetico IS NULL))
GROUP BY zona_id, fuente, sintetico
ORDER BY cantidad_eventos DESC, zona_id ASC, fuente ASC, sintetico ASC
LIMIT %(offset)s, %(limit)s
