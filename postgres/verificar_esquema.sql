
-- Verificación del esquema PostgreSQL.

SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'public'
AND table_type = 'BASE TABLE';

-- Llaves primarias y foráneas.

SELECT table_name, constraint_name, constraint_type
FROM information_schema.table_constraints
WHERE table_schema = 'public'
AND constraint_type IN ('PRIMARY KEY', 'FOREIGN KEY')
ORDER BY table_name;

-- Vistas.

SELECT viewname
FROM pg_views
WHERE schemaname = 'public';

-- Vistas materializadas.

SELECT matviewname, ispopulated
FROM pg_matviews
WHERE schemaname = 'public';

-- Funciones y procedimientos almacenados.

SELECT routine_name, routine_type
FROM information_schema.routines
WHERE routine_schema = 'public';

-- Triggers.

SELECT trigger_name, event_object_table, event_manipulation
FROM information_schema.triggers
WHERE trigger_schema = 'public';

-- Verificación automática.

DO $$
DECLARE
    n_tablas INT;
    n_pk INT;
    n_fk INT;
BEGIN
    SELECT COUNT(*) INTO n_tablas
    FROM information_schema.tables
    WHERE table_schema = 'public'
    AND table_type = 'BASE TABLE';

    SELECT COUNT(*) INTO n_pk
    FROM information_schema.table_constraints
    WHERE table_schema = 'public'
    AND constraint_type = 'PRIMARY KEY';

    SELECT COUNT(*) INTO n_fk
    FROM information_schema.table_constraints
    WHERE table_schema = 'public'
    AND constraint_type = 'FOREIGN KEY';

    IF n_tablas <> 9 OR n_pk <> 9 OR n_fk <> 7 THEN
        RAISE EXCEPTION 'Esquema incompleto';
    END IF;

    IF to_regclass('public.vw_resumen_sensores_ubicacion') IS NULL
       OR to_regclass('public.vw_mediciones_detalladas') IS NULL
       OR to_regclass('public.mv_resumen_mediciones_diarias') IS NULL THEN
        RAISE EXCEPTION 'Faltan vistas';
    END IF;

    IF to_regprocedure('public.fn_registrar_cambio_estado()') IS NULL
       OR to_regprocedure('public.fn_actividad_sensores(varchar,timestamptz,timestamptz)') IS NULL
       OR to_regprocedure('public.sp_cambiar_estado_sensor(varchar,varchar)') IS NULL THEN
        RAISE EXCEPTION 'Faltan funciones o procedimientos';
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM information_schema.triggers
        WHERE trigger_schema = 'public'
        AND event_object_table = 'sensor'
        AND trigger_name = 'trg_cambio_estado_sensor'
    ) THEN
        RAISE EXCEPTION 'Falta el trigger';
    END IF;

    RAISE NOTICE 'Esquema correcto';
END;
$$;
