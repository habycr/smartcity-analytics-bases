"""Despacho, filtros aplicables, estados y límites de consultas."""

from concurrent.futures import ThreadPoolExecutor
from time import perf_counter

from app.adapters import demo, hive, mongo, postgres, spark, spark_live
from app.catalog import ENGINES, HIVE, MONGO, PG, SPARK
from app.contracts import NoCoverage, QueryResult, State, Unavailable

ADAPTERS = {PG: postgres, MONGO: mongo, HIVE: hive, SPARK: spark}


def supported(spec, config, mode):
    if mode == "Demo" and spec.engine != SPARK:
        return spec.filters if spec.engine != HIVE else frozenset()
    adapter = ADAPTERS[spec.engine]
    if spec.engine == HIVE:
        return adapter.supported_filters(config, spec.id)
    return getattr(adapter, "SUPPORTED_FILTERS", {}).get(spec.id, spec.filters)


def run(spec, filters, params, config, mode):
    active = filters.for_fields(supported(spec, config, mode))
    start = perf_counter()
    result = QueryResult(State.PENDING, spec.engine, filters=active.active(), mode=mode)
    result.metadata["filtros_no_aplicables"] = sorted(filters.active().keys() - active.active().keys())
    try:
        limit, offset = params.get("limit", 50), params.get("offset", 0)
        if type(limit) is not int or type(offset) is not int or not 1 <= limit <= spec.max_rows or not 0 <= offset <= 10_000:
            raise NoCoverage("Ajusta el límite y el desplazamiento dentro del rango documentado.")
        recalculate = params.get("recalcular") is True
        params = {key: value for key, value in params.items() if key in set(spec.parameters) | {"solo_anomalias"}}
        params.update(limit=limit, offset=offset)
        adapter = ADAPTERS[spec.engine]
        if spec.engine == SPARK:
            if spec.id == "S05" and params.get("perfil_movilidad") and (
                demo.VARIABLES.get(active.variable, (None,))[0] != "Movilidad"
            ):
                raise NoCoverage("Selecciona una variable de movilidad reconocida en los filtros globales.")
            provider = spark_live if recalculate else spark
            rows, details = provider.execute(spec, active, params, config, mode)
        elif mode == "Demo":
            if spec.engine == HIVE:
                raise Unavailable("Pendiente HiveServer2 y las consultas del equipo. El escenario demo no ejecuta Hadoop.")
            rows, details = demo.execute(spec, active, params)
        else:
            payload = adapter.execute(spec, active, params, config)
            rows, details = payload if isinstance(payload, tuple) else (payload, {})
        result.rows = rows
        result.columns = tuple(details.get("columns") or (rows[0].keys() if rows else []))
        omitted = set(result.metadata["filtros_no_aplicables"]) | set(details.get("filtros_no_aplicables", ()))
        result.metadata.update(details)
        result.metadata["filtros_no_aplicables"] = sorted(omitted)
        result.total = details.get("total")
        result.state = State.HISTORICAL if details.get("historico") else State.OK if rows else State.EMPTY
        if result.state == State.HISTORICAL:
            result.message = "La publicación aprobada corresponde a otros filtros o parámetros. Se muestra con sus metadatos originales."
    except Unavailable as exc:
        result.message = str(exc)
    except NoCoverage as exc:
        result.state, result.message = State.NO_COVERAGE, str(exc)
    except ValueError:
        result.state, result.message = State.ERROR, "Parámetros o datos incompatibles con el contrato. Revisa la descripción y la procedencia."
    except Exception as exc:
        result.state = State.ERROR
        result.message = f"El motor no completó la consulta ({type(exc).__name__})."
    result.duration = perf_counter() - start
    return result


def check_health(config, mode):
    def check(engine):
        if mode == "Demo" and engine in {PG, MONGO}:
            return engine, ("Demo", "Escenario local determinista. Sin conexión al motor.")
        if mode == "Demo" and engine == HIVE:
            return engine, (State.PENDING, "HiveServer2 y SQL del equipo pendientes.")
        try:
            info = spark.health(config, mode) if engine == SPARK else ADAPTERS[engine].health(config)
            return engine, (State.OK, info)
        except Unavailable as exc:
            return engine, (State.PENDING, str(exc))
        except Exception as exc:
            return engine, (State.ERROR, f"Comprobación fallida ({type(exc).__name__}).")

    with ThreadPoolExecutor(max_workers=len(ENGINES)) as pool:
        return dict(pool.map(check, ENGINES))
