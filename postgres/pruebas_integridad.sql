-- SmartCity Analytics | PostgreSQL 16 | Pruebas de integridad
-- Ejecutar en una base de pruebas vacía, después de 01_schema.sql
-- y antes de 02_seed.sql y carga.py.
-- psql -v ON_ERROR_STOP=1 -d smartcity_pruebas -f postgres/pruebas_integridad.sql
-- ROLLBACK revierte los registros y el refresco de prueba de la vista materializada.

BEGIN;

-- Comprobar que ninguna de las nueve tablas contiene datos.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.ubicacion)
       OR EXISTS (SELECT 1 FROM public.categoria_sensor)
       OR EXISTS (SELECT 1 FROM public.tipo_sensor)
       OR EXISTS (SELECT 1 FROM public.organismo_responsable)
       OR EXISTS (SELECT 1 FROM public.usuario)
       OR EXISTS (SELECT 1 FROM public.variable_medicion)
       OR EXISTS (SELECT 1 FROM public.sensor)
       OR EXISTS (SELECT 1 FROM public.medicion)
       OR EXISTS (SELECT 1 FROM public.historial_estado_sensor) THEN
        RAISE EXCEPTION 'Ejecutar las pruebas antes de cargar datos';
    END IF;
END;
$$;

CREATE TEMP TABLE prueba_resultado (
    numero INTEGER GENERATED ALWAYS AS IDENTITY,
    descripcion TEXT NOT NULL,
    resultado TEXT NOT NULL CHECK (resultado = 'OK')
) ON COMMIT DROP;

-- Comprueba que una operación inválida produzca el error esperado.
CREATE FUNCTION pg_temp.esperar_error(
    descripcion TEXT, sentencia TEXT, codigo_esperado TEXT
) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    codigo_obtenido TEXT;
BEGIN
    BEGIN
        EXECUTE sentencia;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS codigo_obtenido = RETURNED_SQLSTATE;
        IF codigo_obtenido <> codigo_esperado THEN
            RAISE EXCEPTION 'FALLÓ [%]: se esperaba %, se obtuvo %',
                descripcion, codigo_esperado, codigo_obtenido;
        END IF;
        INSERT INTO pg_temp.prueba_resultado(descripcion, resultado)
        VALUES (descripcion, 'OK');
        RETURN;
    END;
    RAISE EXCEPTION 'FALLÓ [%]: la operación inválida fue aceptada', descripcion;
END;
$$;

-- Comprueba que el resultado de una operación válida sea correcto.
CREATE FUNCTION pg_temp.comprobar(descripcion TEXT, condicion BOOLEAN)
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF condicion IS DISTINCT FROM TRUE THEN
        RAISE EXCEPTION 'FALLÓ [%]', descripcion;
    END IF;
    INSERT INTO pg_temp.prueba_resultado(descripcion, resultado)
    VALUES (descripcion, 'OK');
END;
$$;

-- Datos válidos mínimos de prueba, no pertenecen al dataset.
INSERT INTO public.ubicacion (id_ubicacion, nombre_zona, distrito, latitud, longitud)
VALUES ('TST-ZONA-1', 'Zona de prueba', 'Distrito de prueba', 9.930000, -84.090000);
INSERT INTO public.categoria_sensor (id_categoria, nombre_categoria)
VALUES (-900001, 'TST-CATEGORIA');
INSERT INTO public.tipo_sensor (tipo_sensor, id_categoria)
VALUES ('TST-PARTICULAS', -900001);
INSERT INTO public.organismo_responsable (id_organismo, nombre, responsable)
VALUES (-900001, 'TST-ORGANISMO', NULL);
INSERT INTO public.variable_medicion (id_variable, nombre_variable, unidad_canonica)
VALUES (-900001, 'TST-PM25', 'µg/m³');
INSERT INTO public.usuario (id_usuario, nombre, apellido1, apellido2, correo)
VALUES (-900001, 'Nombre Prueba', 'Apellido', NULL, 'Prueba@Ejemplo.com');
INSERT INTO public.sensor
    (id_sensor, nombre, tipo_sensor, fecha_instalacion, estado, id_ubicacion, id_organismo)
VALUES ('TST-SENSOR-1', 'Sensor de prueba', 'TST-PARTICULAS', NULL,
        'activo', 'TST-ZONA-1', -900001);
INSERT INTO public.medicion
    (id_medicion, id_sensor, id_variable, fecha_utc, valor, fuente)
VALUES (-900001, 'TST-SENSOR-1', -900001,
        '2025-01-01 12:00:00+00', -0.125000, 'TST-EPA');

-- Pruebas originales: inserciones válidas y restricciones.
SELECT pg_temp.comprobar('Inserciones válidas, NULL opcionales, correo y medición negativa',
    (SELECT COUNT(*) FROM public.medicion WHERE id_medicion = -900001 AND valor = -0.125000) = 1
    AND (SELECT COUNT(*) FROM public.usuario WHERE id_usuario = -900001 AND apellido2 IS NULL AND correo = 'Prueba@Ejemplo.com') = 1
    AND (SELECT COUNT(*) FROM public.sensor WHERE id_sensor = 'TST-SENSOR-1' AND fecha_instalacion IS NULL) = 1
    AND (SELECT COUNT(*) FROM public.organismo_responsable WHERE id_organismo = -900001 AND responsable IS NULL) = 1);

SELECT pg_temp.esperar_error('PK duplicada de ubicación',
    $q$INSERT INTO public.ubicacion VALUES ('TST-ZONA-1','Otra','Distrito',10,-84)$q$, '23505');
SELECT pg_temp.esperar_error('Latitud fuera de rango',
    $q$INSERT INTO public.ubicacion VALUES ('TST-ZONA-LAT','Fuera','Distrito',91,-84)$q$, '23514');
SELECT pg_temp.esperar_error('Longitud fuera de rango',
    $q$INSERT INTO public.ubicacion VALUES ('TST-ZONA-LON','Fuera','Distrito',10,-181)$q$, '23514');
SELECT pg_temp.esperar_error('Ubicación sin nombre',
    $q$INSERT INTO public.ubicacion VALUES ('TST-ZONA-NULL',NULL,'Distrito',10,-84)$q$, '23502');
SELECT pg_temp.esperar_error('Categoría duplicada',
    $q$INSERT INTO public.categoria_sensor (id_categoria,nombre_categoria) VALUES (-900002,'TST-CATEGORIA')$q$, '23505');
SELECT pg_temp.esperar_error('Tipo de sensor con categoría inexistente',
    $q$INSERT INTO public.tipo_sensor VALUES ('TST-TIPO-INVALIDO', -900002)$q$, '23503');
SELECT pg_temp.esperar_error('Variable duplicada',
    $q$INSERT INTO public.variable_medicion VALUES (-900002,'TST-PM25','µg/m³')$q$, '23505');
SELECT pg_temp.esperar_error('Correo duplicado exacto',
    $q$INSERT INTO public.usuario VALUES (-900002,'Otro','Apellido',NULL,'Prueba@Ejemplo.com')$q$, '23505');
SELECT pg_temp.esperar_error('Sensor con estado no permitido',
    $q$INSERT INTO public.sensor VALUES ('TST-SENSOR-2','Incorrecto','TST-PARTICULAS',NULL,'mantenimiento','TST-ZONA-1',-900001)$q$, '23514');
SELECT pg_temp.esperar_error('Sensor con ubicación inexistente',
    $q$INSERT INTO public.sensor VALUES ('TST-SENSOR-2','Incorrecto','TST-PARTICULAS',NULL,'activo','TST-NO-EXISTE',-900001)$q$, '23503');
SELECT pg_temp.esperar_error('Sensor con organismo inexistente',
    $q$INSERT INTO public.sensor VALUES ('TST-SENSOR-2','Incorrecto','TST-PARTICULAS',NULL,'activo','TST-ZONA-1',-900002)$q$, '23503');
SELECT pg_temp.esperar_error('Sensor sin tipo de sensor',
    $q$INSERT INTO public.sensor VALUES ('TST-SENSOR-2','Incorrecto',NULL,NULL,'activo','TST-ZONA-1',-900001)$q$, '23502');
SELECT pg_temp.esperar_error('Medición con sensor inexistente',
    $q$INSERT INTO public.medicion VALUES (-900002,'TST-NO-EXISTE',-900001,'2025-01-01 12:00:00+00',1,'TST-EPA')$q$, '23503');
SELECT pg_temp.esperar_error('Medición con variable inexistente',
    $q$INSERT INTO public.medicion VALUES (-900002,'TST-SENSOR-1',-900002,'2025-01-01 12:00:00+00',1,'TST-EPA')$q$, '23503');
SELECT pg_temp.esperar_error('Medición sin fecha',
    $q$INSERT INTO public.medicion VALUES (-900002,'TST-SENSOR-1',-900001,NULL,1,'TST-EPA')$q$, '23502');
SELECT pg_temp.esperar_error('No eliminar ubicación referenciada (RESTRICT)',
    $q$DELETE FROM public.ubicacion WHERE id_ubicacion = 'TST-ZONA-1'$q$, '23503');
SELECT pg_temp.esperar_error('No eliminar sensor con mediciones (RESTRICT)',
    $q$DELETE FROM public.sensor WHERE id_sensor = 'TST-SENSOR-1'$q$, '23503');

-- Nuevas pruebas: historial, vistas, función, procedimiento y trigger.
SELECT pg_temp.esperar_error('Historial con sensor inexistente',
    $q$INSERT INTO public.historial_estado_sensor (id_historial,id_sensor,estado_anterior,estado_nuevo)
       VALUES (-900001,'TST-NO-EXISTE','activo','inactivo')$q$, '23503');
SELECT pg_temp.esperar_error('Historial con estado inválido',
    $q$INSERT INTO public.historial_estado_sensor (id_historial,id_sensor,estado_anterior,estado_nuevo)
       VALUES (-900001,'TST-SENSOR-1','activo','otro')$q$, '23514');
SELECT pg_temp.esperar_error('Historial sin cambio de estado',
    $q$INSERT INTO public.historial_estado_sensor (id_historial,id_sensor,estado_anterior,estado_nuevo)
       VALUES (-900001,'TST-SENSOR-1','activo','activo')$q$, '23514');

SELECT pg_temp.comprobar('Vista de resumen de sensores',
    (SELECT COUNT(*) FROM public.vw_resumen_sensores_ubicacion
     WHERE id_ubicacion = 'TST-ZONA-1' AND cantidad_sensores = 1
       AND sensores_activos = 1 AND sensores_inactivos = 0) = 1);
SELECT pg_temp.comprobar('Vista de mediciones detalladas',
    (SELECT COUNT(*) FROM public.vw_mediciones_detalladas
     WHERE id_medicion = -900001 AND id_sensor = 'TST-SENSOR-1'
       AND nombre_variable = 'TST-PM25' AND valor = -0.125000) = 1);

SELECT pg_temp.comprobar('Función de actividad: intervalo con una medición',
    (SELECT COUNT(*) FROM public.fn_actividad_sensores('TST-ZONA-1',
        '2025-01-01 00:00:00+00', '2025-01-02 00:00:00+00')
     WHERE id_sensor = 'TST-SENSOR-1' AND cantidad_mediciones = 1
       AND primera_medicion = '2025-01-01 12:00:00+00'
       AND ultima_medicion = '2025-01-01 12:00:00+00') = 1);
SELECT pg_temp.comprobar('Función de actividad: fecha final excluida',
    (SELECT COUNT(*) FROM public.fn_actividad_sensores('TST-ZONA-1',
        '2025-01-01 00:00:00+00', '2025-01-01 12:00:00+00')
     WHERE id_sensor = 'TST-SENSOR-1' AND cantidad_mediciones = 0
       AND primera_medicion IS NULL AND ultima_medicion IS NULL) = 1);

CALL public.sp_cambiar_estado_sensor('TST-SENSOR-1', 'inactivo');
SELECT pg_temp.comprobar('Procedimiento cambia el estado',
    (SELECT estado FROM public.sensor WHERE id_sensor = 'TST-SENSOR-1') = 'inactivo');
SELECT pg_temp.comprobar('Trigger registra el cambio automáticamente',
    (SELECT COUNT(*) FROM public.historial_estado_sensor
     WHERE id_sensor = 'TST-SENSOR-1' AND estado_anterior = 'activo'
       AND estado_nuevo = 'inactivo' AND fecha_cambio IS NOT NULL) = 1);

CALL public.sp_cambiar_estado_sensor('TST-SENSOR-1', 'inactivo');
SELECT pg_temp.comprobar('Trigger no registra un estado sin cambios',
    (SELECT COUNT(*) FROM public.historial_estado_sensor
     WHERE id_sensor = 'TST-SENSOR-1') = 1);

-- P0001 es el código por defecto de RAISE EXCEPTION en PL/pgSQL.
SELECT pg_temp.esperar_error('Procedimiento rechaza estado inválido',
    $q$CALL public.sp_cambiar_estado_sensor('TST-SENSOR-1','otro')$q$, 'P0001');
SELECT pg_temp.esperar_error('Procedimiento rechaza sensor inexistente',
    $q$CALL public.sp_cambiar_estado_sensor('TST-NO-EXISTE','activo')$q$, 'P0001');

SELECT pg_temp.comprobar('Vista refleja el nuevo estado',
    (SELECT COUNT(*) FROM public.vw_resumen_sensores_ubicacion
     WHERE id_ubicacion = 'TST-ZONA-1' AND cantidad_sensores = 1
       AND sensores_activos = 0 AND sensores_inactivos = 1) = 1);

REFRESH MATERIALIZED VIEW public.mv_resumen_mediciones_diarias;
SELECT pg_temp.comprobar('Vista materializada calcula estadísticas diarias',
    (SELECT COUNT(*) FROM public.mv_resumen_mediciones_diarias
     WHERE fecha = '2025-01-01' AND id_variable = -900001
       AND cantidad_mediciones = 1 AND promedio = -0.125000
       AND valor_minimo = -0.125000 AND valor_maximo = -0.125000) = 1);

-- Resumen de pruebas antes de revertir los datos.
SELECT numero, descripcion, resultado
FROM pg_temp.prueba_resultado
ORDER BY numero;

DO $$
DECLARE total INT;
BEGIN
    SELECT COUNT(*) INTO total FROM pg_temp.prueba_resultado;
    IF total <> 32 THEN
        RAISE EXCEPTION 'Cantidad de pruebas incorrecta: %; se esperaban 32', total;
    END IF;
    RAISE NOTICE 'OK: % pruebas de integridad superadas', total;
END;
$$;

ROLLBACK;

-- Comprobación final: las nueve tablas deben contener cero registros.
SELECT 'ubicacion' AS tabla, COUNT(*) AS registros FROM public.ubicacion
UNION ALL SELECT 'categoria_sensor', COUNT(*) FROM public.categoria_sensor
UNION ALL SELECT 'tipo_sensor', COUNT(*) FROM public.tipo_sensor
UNION ALL SELECT 'organismo_responsable', COUNT(*) FROM public.organismo_responsable
UNION ALL SELECT 'usuario', COUNT(*) FROM public.usuario
UNION ALL SELECT 'variable_medicion', COUNT(*) FROM public.variable_medicion
UNION ALL SELECT 'sensor', COUNT(*) FROM public.sensor
UNION ALL SELECT 'medicion', COUNT(*) FROM public.medicion
UNION ALL SELECT 'historial_estado_sensor', COUNT(*) FROM public.historial_estado_sensor;
