-- C04 | Numeración de sensores por nombre (función de ventana).
SELECT ROW_NUMBER() OVER (ORDER BY nombre, id_sensor) AS numero,
       id_sensor,
       nombre
FROM public.sensor
ORDER BY numero;
