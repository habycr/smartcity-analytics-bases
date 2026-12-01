-- Temperatura canónica; °C y °F permanecen en grupos diferentes.
SELECT unidad, fuente, sintetico, COUNT(*) AS cantidad_mediciones,
       AVG(valor) AS temperatura_promedio
FROM ${hivevar:base}.lecturas
WHERE variable='temperatura'
  AND ('${hivevar:desde}'='' OR fecha_utc>=CAST('${hivevar:desde}' AS TIMESTAMP))
  AND ('${hivevar:hasta}'='' OR fecha_utc<CAST('${hivevar:hasta}' AS TIMESTAMP))
  AND ('${hivevar:zona_id}'='' OR zona_id='${hivevar:zona_id}')
  AND ('${hivevar:sintetico}'='' OR sintetico=CAST('${hivevar:sintetico}' AS BOOLEAN))
GROUP BY unidad, fuente, sintetico
ORDER BY unidad ASC, fuente ASC, sintetico ASC;
