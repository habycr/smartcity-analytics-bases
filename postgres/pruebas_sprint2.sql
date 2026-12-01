-- psql -v ON_ERROR_STOP=1 -f postgres/pruebas_sprint2.sql
-- Pruebas aisladas: no requieren seed, no modifican datos existentes.
BEGIN;
SET LOCAL TIME ZONE 'UTC';
DO $$
DECLARE
  cat bigint; org bigint; var bigint; mid bigint;
  sid text := 'SPRINT2-TEST-SENSOR-' || txid_current();
  zid text := 'SPRINT2-TEST-ZONA-' || txid_current();
  typ text := 'SPRINT2-TEST-TIPO-' || txid_current();
  n bigint;
  restriccion text;
BEGIN
  IF (SELECT count(*) FROM public.vw_mediciones_detalle) <> (SELECT count(*) FROM public.medicion) THEN RAISE EXCEPTION 'Vista detalle: conteo incorrecto'; END IF;
  IF (SELECT count(*) FROM public.vw_catalogo_sensores) <> (SELECT count(*) FROM public.sensor) THEN RAISE EXCEPTION 'Vista catalogo: conteo incorrecto'; END IF;
  IF (SELECT count(*) FROM public.vw_exportacion_hdfs) <> (SELECT count(*) FROM public.medicion) THEN RAISE EXCEPTION 'Vista exportacion: conteo incorrecto'; END IF;
  INSERT INTO public.ubicacion VALUES(zid,'Prueba sprint2','Prueba',0,0);
  INSERT INTO public.categoria_sensor(nombre_categoria) VALUES(typ) RETURNING id_categoria INTO cat;
  INSERT INTO public.tipo_sensor VALUES(typ,cat);
  INSERT INTO public.organismo_responsable(nombre) VALUES(typ) RETURNING id_organismo INTO org;
  INSERT INTO public.variable_medicion(nombre_variable,unidad_canonica) VALUES(typ,'u') RETURNING id_variable INTO var;
  BEGIN
    INSERT INTO public.sensor VALUES(sid,'Prueba',typ,CURRENT_DATE+1,'activo',zid,org);
    RAISE EXCEPTION 'Fecha futura no rechazada';
  EXCEPTION WHEN check_violation THEN NULL;
  END;
  INSERT INTO public.sensor VALUES(sid,'Prueba',typ,NULL,'activo',zid,org);
  IF NOT EXISTS(SELECT 1 FROM public.vw_actividad_sensores WHERE id_sensor=sid AND cantidad_mediciones=0) THEN RAISE EXCEPTION 'Sensor sin actividad ausente'; END IF;
  IF NOT EXISTS(SELECT 1 FROM public.vw_resumen_sensores_ubicacion WHERE id_ubicacion=zid AND cantidad_sensores=1 AND sensores_activos=1) THEN RAISE EXCEPTION 'Resumen incorrecto'; END IF;
  BEGIN
    UPDATE public.sensor SET fecha_instalacion=CURRENT_DATE+1 WHERE id_sensor=sid;
    RAISE EXCEPTION 'Actualizacion futura aceptada';
  EXCEPTION WHEN check_violation THEN NULL; END;
  BEGIN
    INSERT INTO public.medicion(id_sensor,id_variable,fecha_utc,valor,fuente) VALUES(sid,var,'2025-01-01 00:00:00+00','NaN','PRUEBA');
    RAISE EXCEPTION 'NaN no rechazado';
  EXCEPTION WHEN check_violation THEN NULL; END;
  BEGIN
    INSERT INTO public.medicion(id_sensor,id_variable,fecha_utc,valor,fuente) VALUES(sid,var,'2025-01-01 00:00:00+00',1,'   ');
    RAISE EXCEPTION 'Fuente vacia no rechazada';
  EXCEPTION WHEN check_violation THEN NULL; END;
  INSERT INTO public.medicion(id_sensor,id_variable,fecha_utc,valor,fuente) VALUES(sid,var,'2025-01-01 00:00:00+00',-2,'DEMO - generado por 02_seed.sql') RETURNING id_medicion INTO mid;
  IF NOT EXISTS(SELECT 1 FROM public.vw_exportacion_hdfs WHERE id_observacion=mid::text AND valor=-2 AND sintetico IS TRUE) THEN RAISE EXCEPTION 'Exportacion incorrecta'; END IF;
  IF EXISTS(SELECT 1 FROM public.auditoria_cambios WHERE tabla='public.medicion' AND nuevo->>'id_medicion'=mid::text) THEN RAISE EXCEPTION 'Insercion de medicion auditada indebidamente'; END IF;
  REFRESH MATERIALIZED VIEW public.mv_indicadores_diarios;
  IF NOT EXISTS(SELECT 1 FROM public.mv_indicadores_diarios WHERE zona_id=zid AND dia_utc='2025-01-01' AND promedio=-2 AND cantidad_mediciones=1) THEN RAISE EXCEPTION 'Materializada incorrecta'; END IF;
  UPDATE public.medicion SET valor=-3 WHERE id_medicion=mid;
  UPDATE public.sensor SET estado='inactivo' WHERE id_sensor=sid;
  UPDATE public.sensor SET estado='inactivo' WHERE id_sensor=sid;
  DELETE FROM public.medicion WHERE id_medicion=mid;
  -- El trigger histórico conserva una referencia RESTRICT al sensor.
  -- Verificarla antes de limpiar exclusivamente el historial de esta prueba.
  IF (SELECT count(*) FROM public.historial_estado_sensor WHERE id_sensor=sid
      AND estado_anterior='activo' AND estado_nuevo='inactivo') <> 1 THEN
    RAISE EXCEPTION 'Historial de estado incorrecto';
  END IF;
  BEGIN
    DELETE FROM public.sensor WHERE id_sensor=sid;
    RAISE EXCEPTION 'FK del historial no impidio el borrado';
  EXCEPTION WHEN foreign_key_violation THEN
    GET STACKED DIAGNOSTICS restriccion = CONSTRAINT_NAME;
    IF restriccion <> 'fk_historial_sensor' THEN RAISE; END IF;
  END;
  DELETE FROM public.historial_estado_sensor WHERE id_sensor=sid;
  DELETE FROM public.sensor WHERE id_sensor=sid;
  SELECT count(*) INTO n FROM public.auditoria_cambios WHERE tabla='public.sensor' AND (anterior->>'id_sensor'=sid OR nuevo->>'id_sensor'=sid);
  IF n<>3 THEN RAISE EXCEPTION 'Auditoria sensor: esperado 3, obtenido %',n; END IF;
  SELECT count(*) INTO n FROM public.auditoria_cambios WHERE tabla='public.medicion' AND anterior->>'id_medicion'=mid::text;
  IF n<>2 THEN RAISE EXCEPTION 'Auditoria medicion: esperado 2, obtenido %',n; END IF;
  IF NOT EXISTS(SELECT 1 FROM public.auditoria_cambios WHERE tabla='public.medicion' AND operacion='UPDATE' AND anterior->>'id_medicion'=mid::text AND (anterior->>'valor')::numeric=-2 AND (nuevo->>'valor')::numeric=-3) THEN RAISE EXCEPTION 'OLD/NEW incorrectos'; END IF;
  RAISE NOTICE 'OK: vistas, materializada, validadores y auditoria';
END $$;
ROLLBACK;
-- Las secuencias IDENTITY pueden avanzar incluso tras ROLLBACK.
