-- Verificador extendido de Javier. Solo lectura; ejecutar con psql ON_ERROR_STOP=1.
-- Contrato del modelo completo de development + paquete de Dylan; no sustituye
-- verificar_esquema.sql, que se ejecuta ANTES de instalar Sprint 2.
DO $$
DECLARE r record; actual text[]; n integer;
BEGIN
  IF current_setting('server_version_num')::integer < 160000 THEN
    RAISE EXCEPTION 'Se requiere PostgreSQL 16 o posterior';
  END IF;
  SELECT count(*) INTO n FROM pg_class WHERE relnamespace='public'::regnamespace AND relkind='r';
  IF n<>10 THEN RAISE EXCEPTION 'Tablas: esperado 10, obtenido %',n; END IF;
  IF (SELECT count(*) FROM pg_constraint WHERE connamespace='public'::regnamespace AND contype='p')<>10
     OR (SELECT count(*) FROM pg_constraint WHERE connamespace='public'::regnamespace AND contype='f')<>7 THEN
    RAISE EXCEPTION 'Se esperaban 10 PK y las 7 FK originales';
  END IF;
  IF EXISTS (SELECT 1 FROM pg_constraint WHERE connamespace='public'::regnamespace
             AND contype='f' AND (NOT convalidated OR confdeltype<>'r')) THEN
    RAISE EXCEPTION 'FK no validada o sin ON DELETE RESTRICT';
  END IF;
  FOR r IN SELECT * FROM (VALUES
    ('vw_resumen_sensores_ubicacion',ARRAY['id_ubicacion:character varying(64)','nombre_zona:character varying(150)','distrito:character varying(120)','cantidad_sensores:bigint','sensores_activos:bigint','sensores_inactivos:bigint']),
    ('vw_catalogo_sensores',ARRAY['id_sensor:character varying(64)','nombre_sensor:character varying(150)','tipo_sensor:character varying(80)','nombre_categoria:character varying(100)','fecha_instalacion:date','estado:character varying(20)','id_ubicacion:character varying(64)','nombre_zona:character varying(150)','distrito:character varying(120)','latitud:numeric(9,6)','longitud:numeric(9,6)','id_organismo:bigint','organismo:character varying(180)','responsable:character varying(180)']),
    ('vw_mediciones_detalle',ARRAY['id_medicion:bigint','id_sensor:character varying(64)','id_ubicacion:character varying(64)','tipo_sensor:character varying(80)','variable:character varying(120)','unidad:character varying(40)','valor:numeric(18,6)','fecha_utc:timestamp with time zone','fuente:character varying(180)','latitud:numeric(9,6)','longitud:numeric(9,6)']),
    ('vw_actividad_sensores',ARRAY['id_sensor:character varying(64)','nombre_sensor:character varying(150)','id_ubicacion:character varying(64)','estado:character varying(20)','cantidad_mediciones:bigint','primera_medicion:timestamp with time zone','ultima_medicion:timestamp with time zone']),
    ('vw_exportacion_hdfs',ARRAY['id_observacion:text','sensor_id:character varying(64)','zona_id:character varying(64)','tipo_sensor:character varying(80)','variable:character varying(120)','valor:numeric(18,6)','unidad:character varying(40)','fecha_utc:timestamp with time zone','fuente:character varying(180)','sintetico:boolean','latitud:numeric(9,6)','longitud:numeric(9,6)']),
    ('mv_indicadores_diarios',ARRAY['dia_utc:date','zona_id:character varying(64)','variable:character varying(120)','unidad:character varying(40)','fuente:character varying(180)','sintetico:boolean','cantidad_mediciones:bigint','promedio:numeric','minimo:numeric','maximo:numeric']),
    ('auditoria_cambios',ARRAY['id_auditoria:bigint','tabla:text','operacion:text','fecha_utc:timestamp with time zone','usuario_bd:text','anterior:jsonb','nuevo:jsonb'])
  ) AS contratos(nombre,columnas) LOOP
    SELECT array_agg(a.attname||':'||format_type(a.atttypid,a.atttypmod) ORDER BY a.attnum)
    INTO actual FROM pg_attribute a WHERE a.attrelid=to_regclass('public.'||r.nombre)
      AND a.attnum>0 AND NOT a.attisdropped;
    IF actual IS DISTINCT FROM r.columnas THEN
      RAISE EXCEPTION 'Contrato incompatible para %: %',r.nombre,actual;
    END IF;
  END LOOP;
  IF (SELECT count(*) FROM pg_views WHERE schemaname='public')<>6
     OR to_regclass('public.vw_mediciones_detalladas') IS NULL
     OR (SELECT count(*) FROM pg_matviews WHERE schemaname='public')<>2
     OR to_regclass('public.mv_resumen_mediciones_diarias') IS NULL THEN
    RAISE EXCEPTION 'Faltan vistas históricas o de Sprint 2';
  END IF;
  IF NOT EXISTS (
    SELECT 1 FROM pg_index i WHERE i.indexrelid=to_regclass('public.uq_mv_indicadores_diarios')
      AND i.indrelid='public.mv_indicadores_diarios'::regclass
      AND i.indisunique AND i.indisvalid AND i.indisready AND i.indnullsnotdistinct
      AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indnkeyatts=6 AND i.indnatts=6
      AND (SELECT array_agg(a.attname::text ORDER BY k.ord)
           FROM unnest(i.indkey) WITH ORDINALITY k(num,ord)
           JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.num)
          =ARRAY['dia_utc','zona_id','variable','unidad','fuente','sintetico']
  ) THEN RAISE EXCEPTION 'Índice único de la materializada incompatible'; END IF;
  IF NOT (SELECT relispopulated FROM pg_class WHERE oid='public.mv_indicadores_diarios'::regclass) THEN
    RAISE EXCEPTION 'Materializada no poblada; CONCURRENTLY requiere población previa';
  END IF;
  FOR r IN SELECT * FROM (VALUES
    ('sensor','trg_cambio_estado_sensor','fn_registrar_cambio_estado'),
    ('sensor','trg_validar_fecha_instalacion','fn_validar_fecha_instalacion'),
    ('sensor','trg_auditar_sensor','fn_auditar_cambio'),
    ('medicion','trg_validar_medicion','fn_validar_medicion'),
    ('medicion','trg_auditar_medicion','fn_auditar_cambio')
  ) AS requeridos(tabla,nombre,funcion) LOOP
    IF NOT EXISTS(SELECT 1 FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid
      WHERE t.tgrelid=to_regclass('public.'||r.tabla) AND t.tgname=r.nombre
      AND NOT t.tgisinternal AND t.tgenabled='O'
      AND p.proname=r.funcion AND p.pronamespace='public'::regnamespace) THEN
      RAISE EXCEPTION 'Trigger ausente/incompatible/deshabilitado: %',r.nombre;
    END IF;
  END LOOP;
  IF to_regprocedure('public.fn_actividad_sensores(character varying,timestamp with time zone,timestamp with time zone)') IS NULL
     OR to_regprocedure('public.sp_cambiar_estado_sensor(character varying,character varying)') IS NULL THEN
    RAISE EXCEPTION 'Falta función o procedimiento histórico';
  END IF;
  IF (SELECT count(*) FROM pg_proc WHERE pronamespace='public'::regnamespace
      AND proname IN ('fn_validar_fecha_instalacion','fn_validar_medicion','fn_auditar_cambio')
      AND prorettype='trigger'::regtype AND NOT prosecdef AND pronargs=0)<>3 THEN
    RAISE EXCEPTION 'Se requieren las tres funciones trigger SECURITY INVOKER';
  END IF;
  IF NOT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='public.auditoria_cambios'::regclass
       AND attname='id_auditoria' AND attidentity='a') THEN
    RAISE EXCEPTION 'Auditoría sin identidad GENERATED ALWAYS';
  END IF;
  IF NOT EXISTS(SELECT 1 FROM pg_index i WHERE i.indexrelid=to_regclass('public.idx_auditoria_tabla_fecha')
    AND i.indrelid='public.auditoria_cambios'::regclass AND i.indisvalid AND i.indisready
    AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indnkeyatts=2
    AND (SELECT array_agg(a.attname::text ORDER BY k.ord)
      FROM unnest(i.indkey) WITH ORDINALITY k(num,ord)
      JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.num)=ARRAY['tabla','fecha_utc']) THEN
    RAISE EXCEPTION 'Índice de auditoría ausente/incompatible';
  END IF;
  RAISE NOTICE 'PASS: contrato extendido, 10 tablas/10 PK/7 FK, vistas, índice, funciones y triggers';
END $$;
