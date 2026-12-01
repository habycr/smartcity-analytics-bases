-- Actividad diaria UTC; [desde,hasta). Ausencia de fila NO equivale a cero.
SELECT sensor_id, CAST(fecha_utc AS DATE) AS periodo_utc, fuente, sintetico,
       COUNT(*) AS cantidad_mediciones
FROM ${hivevar:base}.lecturas
WHERE ('${hivevar:desde}'='' OR fecha_utc>=CAST('${hivevar:desde}' AS TIMESTAMP))
  AND ('${hivevar:hasta}'='' OR fecha_utc<CAST('${hivevar:hasta}' AS TIMESTAMP))
  AND ('${hivevar:zona_id}'='' OR zona_id='${hivevar:zona_id}')
  AND ('${hivevar:sintetico}'='' OR sintetico=CAST('${hivevar:sintetico}' AS BOOLEAN))
GROUP BY sensor_id, CAST(fecha_utc AS DATE), fuente, sintetico
ORDER BY periodo_utc ASC, sensor_id ASC, fuente ASC, sintetico ASC;
