"""Cálculo Spark bajo demanda en un proceso aislado y con argumentos permitidos."""

from datetime import datetime
import json
import os
from pathlib import Path
import signal
from subprocess import DEVNULL, Popen, TimeoutExpired
from tempfile import TemporaryDirectory
from threading import BoundedSemaphore
from uuid import uuid4

from app.adapters import demo, spark
from app.contracts import NoCoverage, Unavailable

ROOT = Path(__file__).resolve().parents[2]
_SLOT = BoundedSemaphore(1)
_FILTER_FLAGS = {
    "desde": "--desde", "hasta": "--hasta", "zona": "--zona-id", "tipo": "--tipo-sensor",
    "variable": "--variable", "fuente": "--fuente",
}
_PARAM_FLAGS = {
    "granularidad": "--granularidad", "variable_x": "--variable-x", "variable_y": "--variable-y",
    "unidad_x": "--unidad-x", "unidad_y": "--unidad-y", "tipo_sensor_x": "--tipo-sensor-x",
    "tipo_sensor_y": "--tipo-sensor-y", "min_pares": "--min-pares", "ventana_periodos": "--ventana-periodos",
    "umbral_z": "--umbral-z", "min_observaciones": "--min-observaciones", "anio_base": "--anio-base",
    "anio_comparacion": "--anio-comparacion", "perfil": "--perfil-anual", "min_celdas": "--min-celdas",
}


def configured(config, mode):
    interpreter = config.spark_python or ROOT / ".venv-spark" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    return interpreter.is_file() and os.access(interpreter, os.X_OK) and (
        mode == "Demo" or bool(config.spark_input and config.spark_snapshot)
    )


def execute(spec, filters, params, config, mode):
    if spec.id not in spark.APPROVED_IDS - {"S10"} or not configured(config, mode):
        raise Unavailable("El cálculo requiere un intérprete Spark y una entrada curated con snapshot aprobados.")
    if mode == "Demo" and spec.id in {"S02", "S08"}:
        raise NoCoverage("S02/S08 requieren el Parquet de eventos del ETL; usa modo Conectado.")
    if filters.naturaleza == "desconocido" or mode == "Demo" and filters.naturaleza != "sintetico":
        raise NoCoverage("El contrato Spark exige naturaleza conocida. Selecciona Simulado para calcular en demo.")
    if not _SLOT.acquire(blocking=False):
        raise Unavailable("Ya hay un cálculo Spark activo. Reintenta cuando finalice.")
    try:
        with TemporaryDirectory(prefix="smartcity-calculo-") as temp:
            return _calculate(Path(temp), spec, filters, params, config, mode)
    finally:
        _SLOT.release()


def _calculate(work, spec, filters, params, config, mode):
    interpreter = (config.spark_python or ROOT / ".venv-spark" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")).absolute()
    if mode == "Demo":
        path, kind, snapshot = work / "lecturas.jsonl", "jsonl", "dashboard-simulado-noviembre-2025-2026"
        with path.open("w", encoding="utf-8") as file:
            for row in demo.spark_fixture_rows():
                file.write(json.dumps(row, ensure_ascii=False) + "\n")
    else:
        path, kind, snapshot = config.spark_input.absolute(), config.spark_input_format, config.spark_snapshot
        if spec.id in {"S02", "S08"}:
            path, kind = path.parent / "eventos", "parquet"
        if not path.exists():
            raise Unavailable("No está disponible la entrada curated configurada.")
    run_id = f"dashboard-{spec.id}-{uuid4().hex[:10]}"
    root = work / "resultados"
    arguments = [str(interpreter), "-m", "spark.exportar", "--consulta", spec.id, "--entrada", str(path),
                 "--formato", kind, "--salida", str(root), "--snapshot-id", snapshot, "--run-id", run_id]
    for name, value in filters.active().items():
        if name in _FILTER_FLAGS:
            normalized = value.isoformat() if isinstance(value, datetime) else value
            arguments.append(f"{_FILTER_FLAGS[name]}={normalized}")
        elif name == "naturaleza":
            arguments.extend(("--datos", "sinteticos" if value == "sintetico" else "reales"))
    for name in spec.parameters:
        value = params.get(name)
        if name in _PARAM_FLAGS and value is not None:
            arguments.append(f"{_PARAM_FLAGS[name]}={value}")
    if params.get("perfil_movilidad"):
        arguments.append("--perfil-movilidad")
    environment = {key: os.environ[key] for key in ("PATH", "JAVA_HOME", "HADOOP_HOME", "PYSPARK_SUBMIT_ARGS", "LANG", "LC_ALL", "SystemRoot", "WINDIR", "TEMP", "TMP", "USERPROFILE", "COMSPEC", "PATHEXT") if key in os.environ}
    environment.update(SPARK_LOCAL_IP="127.0.0.1", PYSPARK_PYTHON=str(interpreter),
                       PYTHONDONTWRITEBYTECODE="1", TMPDIR=str(work), SPARK_LOCAL_DIRS=str(work))
    with Popen(arguments, cwd=ROOT, env=environment, start_new_session=(os.name != "nt"), stdout=DEVNULL, stderr=DEVNULL) as process:
        try:
            status = process.wait(timeout=config.spark_timeout)
        except TimeoutExpired:
            if os.name == "nt":
                from subprocess import run
                run(["taskkill", "/PID", str(process.pid), "/T", "/F"], stdout=DEVNULL, stderr=DEVNULL, check=False)
                if process.poll() is None: process.kill()
            else:
                os.killpg(process.pid, signal.SIGKILL)
            raise NoCoverage("Spark excedió el tiempo de espera. Acota la población y reintenta.") from None
    if status:
        raise ValueError("Spark rechazó la entrada o los parámetros.")
    rows, metadata = spark.read_run(root / run_id, spec, filters, params, mode)
    return rows, metadata | {"ejecucion": "Cálculo Spark bajo demanda"}
