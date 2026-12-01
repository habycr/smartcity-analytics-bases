-- Javier: casos de borde independientes de la prueba entregada por Dylan.
-- Solo en copia local: refresca la MV dentro de la transacción y termina ROLLBACK.
-- Las secuencias no son transaccionales. ON_ERROR_STOP=1 es obligatorio.
BEGIN;
SET LOCAL TIME ZONE 'Pacific/Auckland';
CREATE TEMP TABLE resultados_s2(caso text PRIMARY KEY) ON COMMIT DROP;
CREATE FUNCTION pg_temp.comprobar(caso text, condicion boolean) RETURNS void
LANGUAGE plpgsql AS $$ BEGIN
  IF condicion IS DISTINCT FROM true THEN RAISE EXCEPTION 'FAIL: %',caso; END IF;
  INSERT INTO resultados_s2 VALUES(caso);
END $$;
CREATE FUNCTION pg_temp.rechazar(caso text, sentencia text, esperado text) RETURNS void
LANGUAGE plpgsql AS $$ DECLARE recibido text; BEGIN
  BEGIN
    EXECUTE sentencia;
  EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS recibido=RETURNED_SQLSTATE;
  END;
  PERFORM pg_temp.comprobar(caso, recibido IS NOT DISTINCT FROM esperado);
END $$;

-- Tipo sin precisión limitada: permite probar la defensa Infinity del trigger.
CREATE TEMP TABLE finitos(valor numeric, fuente text) ON COMMIT DROP;
CREATE TRIGGER validar_finitos BEFORE INSERT OR UPDATE ON finitos
FOR EACH ROW EXECUTE FUNCTION public.fn_validar_medicion();

DO $$
DECLARE
  suf text := txid_current()::text;
  sid text := '000-S2-A-'||suf; sid0 text := '000-S2-B-'||suf;
  zid text := '000-S2-Z-'||suf; z0 text := '000-S2-VACIA-'||suf;
  tipo text := 'S2-TIPO-'||suf;
  cat bigint; org bigint; var bigint; var2 bigint; var10 bigint; mid bigint;
  n bigint; restriccion text; inicio timestamptz := clock_timestamp();
  q text; hoy date := (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')::date;
BEGIN
  INSERT INTO public.ubicacion VALUES(zid,'Sintética pruebas','Pruebas',9.123456,-84.123456),
                                       (z0,'Sintética sin sensores','Pruebas',0,0);
  INSERT INTO public.categoria_sensor(nombre_categoria) VALUES(tipo) RETURNING id_categoria INTO cat;
  INSERT INTO public.tipo_sensor VALUES(tipo,cat);
  INSERT INTO public.organismo_responsable(nombre) VALUES(tipo) RETURNING id_organismo INTO org;
  INSERT INTO public.variable_medicion(nombre_variable,unidad_canonica) VALUES('S2-PM25-'||suf,'µg/m³') RETURNING id_variable INTO var;
  INSERT INTO public.variable_medicion(nombre_variable,unidad_canonica) VALUES('S2-TEMP-'||suf,'°C') RETURNING id_variable INTO var2;
  INSERT INTO public.variable_medicion(nombre_variable,unidad_canonica) VALUES('S2-PM10-'||suf,'µg/m³') RETURNING id_variable INTO var10;
  PERFORM pg_temp.rechazar('fecha futura INSERT UTC',format('INSERT INTO public.sensor VALUES(%L,%L,%L,%L,%L,%L,%s)',sid,'Prueba',tipo,hoy+1,'activo',zid,org),'23514');
  INSERT INTO public.sensor VALUES(sid,'Sintético A',tipo,hoy,'activo',zid,org),
                                  (sid0,'Sintético B',tipo,NULL,'inactivo',zid,org);
  PERFORM pg_temp.comprobar('fecha actual UTC y NULL INSERT',
    (SELECT count(*)=2 FROM public.sensor WHERE id_sensor IN(sid,sid0)));
  PERFORM pg_temp.rechazar('fecha futura UPDATE UTC',format('UPDATE public.sensor SET fecha_instalacion=%L WHERE id_sensor=%L',hoy+1,sid),'23514');
  UPDATE public.sensor SET fecha_instalacion=NULL WHERE id_sensor=sid;
  PERFORM pg_temp.comprobar('fecha NULL UPDATE',(SELECT fecha_instalacion IS NULL FROM public.sensor WHERE id_sensor=sid));
  UPDATE public.sensor SET fecha_instalacion=hoy-1 WHERE id_sensor=sid;
  PERFORM pg_temp.comprobar('fecha pasada UPDATE',(SELECT fecha_instalacion=hoy-1 FROM public.sensor WHERE id_sensor=sid));
  PERFORM pg_temp.comprobar('zona sin sensores devuelve ceros',EXISTS(
    SELECT 1 FROM public.vw_resumen_sensores_ubicacion WHERE id_ubicacion=z0
    AND cantidad_sensores=0 AND sensores_activos=0 AND sensores_inactivos=0));
  PERFORM pg_temp.comprobar('resumen activos e inactivos',EXISTS(
    SELECT 1 FROM public.vw_resumen_sensores_ubicacion WHERE id_ubicacion=zid
    AND cantidad_sensores=2 AND sensores_activos=1 AND sensores_inactivos=1));
  PERFORM pg_temp.comprobar('actividad conserva sensor sin lecturas y fechas NULL',EXISTS(
    SELECT 1 FROM public.vw_actividad_sensores WHERE id_sensor=sid0
    AND cantidad_mediciones=0 AND primera_medicion IS NULL AND ultima_medicion IS NULL));
  q:=format('INSERT INTO public.medicion(id_sensor,id_variable,fecha_utc,valor,fuente) VALUES(%L,%s,%L,%%s,%%L)',sid,var,'2025-01-01T00:00:00Z');
  PERFORM pg_temp.rechazar('NaN INSERT',format(q,'''NaN''','EPA AQS hourly 2025'),'23514');
  PERFORM pg_temp.rechazar('fuente vacía INSERT',format(q,'1',''),'23514');
  PERFORM pg_temp.rechazar('fuente espacios INSERT',format(q,'1',E' \t\n '),'23514');
  PERFORM pg_temp.rechazar('fuente NULL INSERT',format(q,'1',NULL),'23502');
  PERFORM pg_temp.rechazar('valor NULL INSERT',format(q,'NULL','DEMO - generado por 02_seed.sql'),'23502');
  PERFORM pg_temp.rechazar('Infinity limitado por NUMERIC(18,6)',format(q,'''Infinity''','EPA AQS hourly 2025'),'22003');
  PERFORM pg_temp.rechazar('-Infinity limitado por NUMERIC(18,6)',format(q,'''-Infinity''','EPA AQS hourly 2025'),'22003');
  PERFORM pg_temp.rechazar('trigger Infinity numeric sin límite','INSERT INTO finitos VALUES (''Infinity'',''TEST'')','23514');
  PERFORM pg_temp.rechazar('trigger -Infinity numeric sin límite','INSERT INTO finitos VALUES (''-Infinity'',''TEST'')','23514');
  -- ID BIGINT exacto, sin pasar por float ni modificar la secuencia.
  INSERT INTO public.medicion(id_medicion,id_sensor,id_variable,fecha_utc,valor,fuente)
  VALUES(-9223372036854775807,sid,var,'2024-12-31T23:59:59.999999Z',-2,'EPA AQS hourly 2025');
  mid := -9223372036854775807;
  INSERT INTO public.medicion(id_sensor,id_variable,fecha_utc,valor,fuente) VALUES
    (sid,var,'2025-01-01T00:00:00Z',0,'EPA AQS hourly 2025'),
    (sid,var,'2025-01-01T23:59:59.999999Z',4,'EPA AQS hourly 2025'),
    (sid,var,'2025-01-01T00:00:00Z',6,'DEMO - generado por 02_seed.sql'),
    (sid,var,'2025-01-01T00:00:00Z',7,'FUENTE SIN CLASIFICAR'),
    (sid,var,'2025-01-01T00:00:00Z',7,'FUENTE SIN CLASIFICAR'),
    (sid,var2,'2025-01-01T00:00:00Z',10,'EPA AQS hourly 2025'),
    (sid,var10,'2025-01-01T00:00:00Z',25,'EPA AQS hourly 2025'),
    (sid,var,'2025-01-02T00:00:00Z',999999999999.123456,'DEMO - generado por 02_seed.sql');
  PERFORM pg_temp.comprobar('negativo cero positivo y decimal exactos',
    (SELECT count(*)=9 AND min(valor)=-2 AND max(valor)=999999999999.123456 FROM public.medicion WHERE id_sensor=sid));
  PERFORM pg_temp.comprobar('id observación texto y sensor con ceros',EXISTS(
    SELECT 1 FROM public.vw_exportacion_hdfs WHERE id_observacion='-9223372036854775807'
    AND sensor_id=sid AND left(sensor_id,3)='000' AND zona_id=zid));
  PERFORM pg_temp.comprobar('catálogo relaciones y exportación coordenadas',
    EXISTS(SELECT 1 FROM public.vw_catalogo_sensores WHERE id_sensor=sid
      AND tipo_sensor=tipo AND nombre_categoria=tipo AND id_ubicacion=zid AND id_organismo=org AND organismo=tipo AND responsable IS NULL)
    AND EXISTS(SELECT 1 FROM public.vw_exportacion_hdfs WHERE id_observacion=mid::text
      AND latitud=9.123456 AND longitud=-84.123456 AND unidad='µg/m³' AND valor=-2));
  PERFORM pg_temp.comprobar('PM25 y PM10 separados en exportación',
    (SELECT count(DISTINCT variable)=2 FROM public.vw_exportacion_hdfs
     WHERE sensor_id=sid AND variable IN ('S2-PM25-'||suf,'S2-PM10-'||suf)));
  PERFORM pg_temp.comprobar('UTC conserva instante con sesión distinta',EXISTS(
    SELECT 1 FROM public.vw_exportacion_hdfs WHERE id_observacion=mid::text
    AND fecha_utc='2024-12-31T23:59:59.999999Z'::timestamptz));
  PERFORM pg_temp.comprobar('EPA false DEMO true desconocida NULL',NOT EXISTS(
    SELECT 1 FROM public.vw_exportacion_hdfs WHERE sensor_id=sid AND
      sintetico IS DISTINCT FROM CASE fuente WHEN 'EPA AQS hourly 2025' THEN false
      WHEN 'DEMO - generado por 02_seed.sql' THEN true ELSE NULL::boolean END));
  PERFORM pg_temp.comprobar('catálogo cardinalidad 1 por sensor',
    (SELECT count(*) FROM public.vw_catalogo_sensores)=(SELECT count(*) FROM public.sensor)
    AND NOT EXISTS(SELECT id_sensor FROM public.vw_catalogo_sensores GROUP BY 1 HAVING count(*)<>1));
  PERFORM pg_temp.comprobar('detalle y exportación cardinalidad 1 por lectura',
    (SELECT count(*) FROM public.vw_mediciones_detalle)=(SELECT count(*) FROM public.medicion)
    AND (SELECT count(*) FROM public.vw_exportacion_hdfs)=(SELECT count(*) FROM public.medicion)
    AND NOT EXISTS(SELECT id_observacion FROM public.vw_exportacion_hdfs GROUP BY 1 HAVING count(*)<>1));
  PERFORM pg_temp.comprobar('duplicados naturales se conservan',
    (SELECT count(*)=2 FROM public.vw_exportacion_hdfs WHERE sensor_id=sid AND fuente='FUENTE SIN CLASIFICAR'));
  PERFORM pg_temp.comprobar('INSERT mediciones sin auditoría',NOT EXISTS(
    SELECT 1 FROM public.auditoria_cambios WHERE tabla='public.medicion' AND nuevo->>'id_sensor'=sid));
  PERFORM pg_temp.comprobar('actividad conteo y extremos',EXISTS(
    SELECT 1 FROM public.vw_actividad_sensores WHERE id_sensor=sid AND cantidad_mediciones=9
    AND primera_medicion='2024-12-31T23:59:59.999999Z' AND ultima_medicion='2025-01-02T00:00:00Z'));
  REFRESH MATERIALIZED VIEW public.mv_indicadores_diarios;
  PERFORM pg_temp.comprobar('día UTC y promedio min max conteo',EXISTS(
    SELECT 1 FROM public.mv_indicadores_diarios WHERE zona_id=zid AND variable='S2-PM25-'||suf
    AND fuente='EPA AQS hourly 2025' AND dia_utc='2025-01-01' AND cantidad_mediciones=2
    AND promedio=2 AND minimo=0 AND maximo=4));
  PERFORM pg_temp.comprobar('límite anterior UTC separado',EXISTS(
    SELECT 1 FROM public.mv_indicadores_diarios WHERE zona_id=zid AND dia_utc='2024-12-31'
    AND cantidad_mediciones=1 AND promedio=-2));
  PERFORM pg_temp.comprobar('fuentes variables y unidades separadas siete grupos',
    (SELECT count(*)=7 FROM public.mv_indicadores_diarios WHERE zona_id=zid)
    AND EXISTS(SELECT 1 FROM public.mv_indicadores_diarios WHERE zona_id=zid AND unidad='°C' AND promedio=10)
    AND EXISTS(SELECT 1 FROM public.mv_indicadores_diarios WHERE zona_id=zid AND sintetico IS NULL AND cantidad_mediciones=2 AND promedio=7));
  PERFORM pg_temp.comprobar('MV igual a agregación directa EXCEPT ALL',NOT EXISTS(
    WITH directo AS (
      SELECT (fecha_utc AT TIME ZONE 'UTC')::date dia_utc,zona_id,variable,unidad,fuente,sintetico,
             count(*) cantidad_mediciones,avg(valor) promedio,min(valor) minimo,max(valor) maximo
      FROM public.vw_exportacion_hdfs GROUP BY 1,2,3,4,5,6)
    (SELECT * FROM directo EXCEPT ALL SELECT * FROM public.mv_indicadores_diarios)
    UNION ALL (SELECT * FROM public.mv_indicadores_diarios EXCEPT ALL SELECT * FROM directo)));
  PERFORM pg_temp.rechazar('NaN UPDATE',format('UPDATE public.medicion SET valor=''NaN'' WHERE id_medicion=%s',mid),'23514');
  PERFORM pg_temp.rechazar('fuente vacía UPDATE',format('UPDATE public.medicion SET fuente='''' WHERE id_medicion=%s',mid),'23514');
  PERFORM pg_temp.rechazar('fuente espacios UPDATE',format('UPDATE public.medicion SET fuente=%L WHERE id_medicion=%s',E' \t\n ',mid),'23514');
  UPDATE public.medicion SET valor=-3 WHERE id_medicion=mid;
  PERFORM pg_temp.comprobar('MV permanece anterior hasta REFRESH',EXISTS(
    SELECT 1 FROM public.mv_indicadores_diarios WHERE zona_id=zid AND dia_utc='2024-12-31' AND promedio=-2));
  REFRESH MATERIALIZED VIEW CONCURRENTLY public.mv_indicadores_diarios;
  PERFORM pg_temp.comprobar('REFRESH CONCURRENTLY poblada actualiza',EXISTS(
    SELECT 1 FROM public.mv_indicadores_diarios WHERE zona_id=zid AND dia_utc='2024-12-31' AND promedio=-3));
  PERFORM pg_temp.comprobar('grupo NULL único tras ambos refrescos',
    (SELECT count(*)=1 AND min(cantidad_mediciones)=2 FROM public.mv_indicadores_diarios WHERE zona_id=zid AND sintetico IS NULL));
  SELECT count(*) INTO n FROM public.auditoria_cambios;
  UPDATE public.medicion SET valor=valor WHERE id_medicion=mid;
  UPDATE public.sensor SET nombre=nombre WHERE id_sensor=sid;
  PERFORM pg_temp.comprobar('UPDATE sin cambios sin auditoría',(SELECT count(*)=n FROM public.auditoria_cambios));
  CALL public.sp_cambiar_estado_sensor(sid,'inactivo');
  CALL public.sp_cambiar_estado_sensor(sid,'inactivo');
  PERFORM pg_temp.comprobar('procedimiento historial y auditoría coexisten',
    (SELECT count(*)=1 FROM public.historial_estado_sensor WHERE id_sensor=sid AND estado_anterior='activo' AND estado_nuevo='inactivo')
    AND (SELECT count(*)=1 FROM public.auditoria_cambios WHERE tabla='public.sensor' AND operacion='UPDATE'
      AND anterior->>'id_sensor'=sid AND anterior->>'estado'='activo' AND nuevo->>'estado'='inactivo'));
  DELETE FROM public.medicion WHERE id_sensor=sid;
  PERFORM pg_temp.comprobar('actividad vuelve a cero tras borrar lecturas',EXISTS(
    SELECT 1 FROM public.vw_actividad_sensores WHERE id_sensor=sid
    AND cantidad_mediciones=0 AND primera_medicion IS NULL AND ultima_medicion IS NULL));
  PERFORM pg_temp.comprobar('medición UPDATE OLD NEW y DELETE sin NEW',
    EXISTS(SELECT 1 FROM public.auditoria_cambios WHERE tabla='public.medicion' AND operacion='UPDATE'
      AND anterior->>'id_medicion'=mid::text AND (anterior->>'valor')::numeric=-2 AND (nuevo->>'valor')::numeric=-3)
    AND (SELECT count(*)=9 FROM public.auditoria_cambios WHERE tabla='public.medicion' AND operacion='DELETE' AND anterior->>'id_sensor'=sid AND nuevo IS NULL));
  BEGIN
    DELETE FROM public.sensor WHERE id_sensor=sid;
    RAISE EXCEPTION 'Se esperaba FK historial';
  EXCEPTION WHEN foreign_key_violation THEN
    GET STACKED DIAGNOSTICS restriccion=CONSTRAINT_NAME;
  END;
  PERFORM pg_temp.comprobar('historial RESTRICT preservado',restriccion='fk_historial_sensor');
  DELETE FROM public.historial_estado_sensor WHERE id_sensor=sid;
  DELETE FROM public.sensor WHERE id_sensor IN(sid,sid0);
  PERFORM pg_temp.comprobar('sensor INSERT solo NEW DELETE solo OLD',
    EXISTS(SELECT 1 FROM public.auditoria_cambios WHERE tabla='public.sensor' AND operacion='INSERT' AND nuevo->>'id_sensor'=sid AND anterior IS NULL)
    AND EXISTS(SELECT 1 FROM public.auditoria_cambios WHERE tabla='public.sensor' AND operacion='DELETE' AND anterior->>'id_sensor'=sid AND nuevo IS NULL));
  PERFORM pg_temp.comprobar('auditoría usuario efectivo y hora',NOT EXISTS(
    SELECT 1 FROM public.auditoria_cambios WHERE coalesce(anterior->>'id_sensor',nuevo->>'id_sensor') IN(sid,sid0)
    AND (usuario_bd<>current_user OR fecha_utc<inicio OR fecha_utc>clock_timestamp())));
  PERFORM pg_temp.rechazar('auditoría operación inválida',
    'INSERT INTO public.auditoria_cambios(tabla,operacion) VALUES (''prueba'',''TRUNCATE'')','23514');
END $$;
SELECT 'PASS' AS resultado,caso FROM resultados_s2 ORDER BY caso;
SELECT count(*) AS casos_aprobados FROM resultados_s2;
ROLLBACK;
