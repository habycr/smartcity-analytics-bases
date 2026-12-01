-- Conteo de filas por sensor y procedencia. Sin deduplicación implícita.
SELECT sensor_id, fuente, sintetico, COUNT(*) AS cantidad_mediciones
FROM ${hivevar:base}.lecturas
WHERE ('${hivevar:desde}'='' OR fecha_utc>=CAST('${hivevar:desde}' AS TIMESTAMP))
  AND ('${hivevar:hasta}'='' OR fecha_utc<CAST('${hivevar:hasta}' AS TIMESTAMP))
  AND ('${hivevar:zona_id}'='' OR zona_id='${hivevar:zona_id}')
  AND ('${hivevar:sintetico}'='' OR sintetico=CAST('${hivevar:sintetico}' AS BOOLEAN))
GROUP BY sensor_id, fuente, sintetico
ORDER BY cantidad_mediciones DESC, sensor_id ASC, fuente ASC, sintetico ASC;
