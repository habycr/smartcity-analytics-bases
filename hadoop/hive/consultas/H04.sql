-- Eventos explícitos, nunca mediciones reinterpretadas como eventos.
SELECT zona_id, fuente, sintetico, COUNT(*) AS cantidad_eventos
FROM ${hivevar:base}.eventos
WHERE ('${hivevar:desde}'='' OR fecha_utc>=CAST('${hivevar:desde}' AS TIMESTAMP))
  AND ('${hivevar:hasta}'='' OR fecha_utc<CAST('${hivevar:hasta}' AS TIMESTAMP))
  AND ('${hivevar:zona_id}'='' OR zona_id='${hivevar:zona_id}')
  AND ('${hivevar:sintetico}'='' OR sintetico=CAST('${hivevar:sintetico}' AS BOOLEAN))
GROUP BY zona_id, fuente, sintetico
ORDER BY cantidad_eventos DESC, zona_id ASC, fuente ASC, sintetico ASC;
