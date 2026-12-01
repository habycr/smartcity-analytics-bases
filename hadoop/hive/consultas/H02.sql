-- Un ganador por número de lecturas; empate resuelto por sensor_id ASC.
-- Orígenes se agregan, conservando cantidades por naturaleza y nº de fuentes.
SELECT sensor_id, COUNT(*) AS cantidad_mediciones,
       COUNT(DISTINCT fuente) AS cantidad_fuentes,
       SUM(CASE WHEN sintetico THEN 1 ELSE 0 END) AS cantidad_sinteticas,
       SUM(CASE WHEN NOT sintetico THEN 1 ELSE 0 END) AS cantidad_observadas
FROM ${hivevar:base}.lecturas
WHERE ('${hivevar:desde}'='' OR fecha_utc>=CAST('${hivevar:desde}' AS TIMESTAMP))
  AND ('${hivevar:hasta}'='' OR fecha_utc<CAST('${hivevar:hasta}' AS TIMESTAMP))
  AND ('${hivevar:zona_id}'='' OR zona_id='${hivevar:zona_id}')
  AND ('${hivevar:sintetico}'='' OR sintetico=CAST('${hivevar:sintetico}' AS BOOLEAN))
GROUP BY sensor_id
ORDER BY cantidad_mediciones DESC, sensor_id ASC
LIMIT 1;
