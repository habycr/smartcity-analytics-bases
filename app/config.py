"""Configuración por entorno. Los valores de conexión no forman parte del repr."""

from dataclasses import dataclass, field
from os import environ
from pathlib import Path


def _path(env, name):
    value = env.get(name)
    return Path(value).expanduser() if value else None


@dataclass(frozen=True)
class Config:
    mode: str = "Demo"
    timeout: int = 8
    pg_dsn: str | None = field(default=None, repr=False)
    mongo_uri: str | None = field(default=None, repr=False)
    mongo_db: str = "smartcity_analytics"
    hive_host: str | None = None
    hive_port: int = 10000
    hive_database: str = "default"
    hive_query_dir: Path | None = None
    spark_runs: Path | None = None
    spark_approved: Path | None = None
    spark_demo_runs: Path | None = None
    spark_demo_approved: Path | None = None
    spark_python: Path | None = None
    spark_input: Path | None = None
    spark_input_format: str = "parquet"
    spark_snapshot: str | None = None
    spark_timeout: int = 120

    @classmethod
    def load(cls, env=None):
        env = environ if env is None else env
        mode = env.get("SMARTCITY_MODE", "demo").strip().lower()
        if mode not in {"demo", "conectado"}:
            raise ValueError("SMARTCITY_MODE debe ser demo o conectado.")
        try:
            timeout = int(env.get("SMARTCITY_TIMEOUT", "8"))
            port = int(env.get("SMARTCITY_HIVE_PORT", "10000"))
            spark_timeout = int(env.get("SMARTCITY_SPARK_TIMEOUT", "120"))
        except ValueError as exc:
            raise ValueError("El timeout y el puerto Hive deben ser enteros.") from exc
        if not 1 <= timeout <= 60 or not 1 <= port <= 65535 or not 15 <= spark_timeout <= 600:
            raise ValueError("Tiempo de espera o puerto Hive fuera de rango.")
        spark_format = env.get("SMARTCITY_SPARK_INPUT_FORMAT", "parquet")
        if spark_format not in {"jsonl", "parquet"}:
            raise ValueError("El formato de entrada Spark debe ser parquet o jsonl.")
        return cls(
            mode=mode.capitalize(), timeout=timeout,
            pg_dsn=env.get("SMARTCITY_PG_DSN"), mongo_uri=env.get("SMARTCITY_MONGO_URI"),
            mongo_db=env.get("SMARTCITY_MONGO_DB", "smartcity_analytics"),
            hive_host=env.get("SMARTCITY_HIVE_HOST"), hive_port=port,
            hive_database=env.get("SMARTCITY_HIVE_DB", "default"),
            hive_query_dir=_path(env, "SMARTCITY_HIVE_QUERIES"),
            spark_runs=_path(env, "SMARTCITY_SPARK_RUNS"),
            spark_approved=_path(env, "SMARTCITY_SPARK_APPROVED"),
            spark_demo_runs=_path(env, "SMARTCITY_SPARK_DEMO_RUNS"),
            spark_demo_approved=_path(env, "SMARTCITY_SPARK_DEMO_APPROVED"),
            spark_python=_path(env, "SMARTCITY_SPARK_PYTHON"),
            spark_input=_path(env, "SMARTCITY_SPARK_INPUT"),
            spark_snapshot=env.get("SMARTCITY_SPARK_SNAPSHOT"),
            spark_input_format=spark_format,
            spark_timeout=spark_timeout,
        )
