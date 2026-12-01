BEGIN;
CREATE OR REPLACE FUNCTION public.fn_validar_fecha_instalacion()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.fecha_instalacion > (CURRENT_TIMESTAMP AT TIME ZONE 'UTC')::date THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='Fecha de instalacion futura';
    END IF;
    RETURN NEW;
END;
$$;
CREATE OR REPLACE TRIGGER trg_validar_fecha_instalacion
BEFORE INSERT OR UPDATE OF fecha_instalacion ON public.sensor
FOR EACH ROW EXECUTE FUNCTION public.fn_validar_fecha_instalacion();

CREATE OR REPLACE FUNCTION public.fn_validar_medicion()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.valor::text IN ('NaN','Infinity','-Infinity') THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='Valor no finito';
    END IF;
    IF NEW.fuente ~ '^[[:space:]]*$' THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='Fuente vacia';
    END IF;
    RETURN NEW;
END;
$$;
CREATE OR REPLACE TRIGGER trg_validar_medicion
BEFORE INSERT OR UPDATE ON public.medicion
FOR EACH ROW EXECUTE FUNCTION public.fn_validar_medicion();

CREATE OR REPLACE FUNCTION public.fn_auditar_cambio()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND OLD IS NOT DISTINCT FROM NEW THEN
        RETURN NEW;
    END IF;
    INSERT INTO public.auditoria_cambios(tabla, operacion, anterior, nuevo)
    VALUES (TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME, TG_OP,
            CASE WHEN TG_OP <> 'INSERT' THEN to_jsonb(OLD) END,
            CASE WHEN TG_OP <> 'DELETE' THEN to_jsonb(NEW) END);
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END;
$$;
CREATE OR REPLACE TRIGGER trg_auditar_sensor
AFTER INSERT OR UPDATE OR DELETE ON public.sensor
FOR EACH ROW EXECUTE FUNCTION public.fn_auditar_cambio();
CREATE OR REPLACE TRIGGER trg_auditar_medicion
AFTER UPDATE OR DELETE ON public.medicion
FOR EACH ROW EXECUTE FUNCTION public.fn_auditar_cambio();
COMMIT;
