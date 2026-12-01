BEGIN;
CREATE TABLE IF NOT EXISTS public.auditoria_cambios (
    id_auditoria bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tabla text NOT NULL,
    operacion text NOT NULL CHECK (operacion IN ('INSERT','UPDATE','DELETE')),
    fecha_utc timestamptz NOT NULL DEFAULT clock_timestamp(),
    usuario_bd text NOT NULL DEFAULT current_user,
    anterior jsonb,
    nuevo jsonb
);
CREATE INDEX IF NOT EXISTS idx_auditoria_tabla_fecha
ON public.auditoria_cambios (tabla, fecha_utc);
COMMIT;
