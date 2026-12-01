"""Contratos de fechas, consultas y resultados compartidos por la aplicación."""

from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from enum import StrEnum
from typing import Any


class State(StrEnum):
    OK = "Disponible"
    EMPTY = "Sin resultados"
    NO_COVERAGE = "Sin cobertura"
    PENDING = "Pendiente"
    HISTORICAL = "Histórico"
    ERROR = "Error"


class Unavailable(Exception):
    """Infraestructura o contrato pendiente."""


class NoCoverage(Exception):
    """La población solicitada carece de cobertura."""


@dataclass(frozen=True)
class Filters:
    desde: datetime | None = None
    hasta: datetime | None = None
    zona: str | None = None
    variable: str | None = None
    tipo: str | None = None
    fuente: str | None = None
    naturaleza: str | None = None

    def __post_init__(self):
        for name in ("desde", "hasta"):
            value = getattr(self, name)
            if value is not None:
                if value.utcoffset() is None:
                    raise ValueError("La fecha requiere zona horaria explícita.")
                object.__setattr__(self, name, value.astimezone(timezone.utc))
        if self.desde is not None and self.hasta is not None and self.desde >= self.hasta:
            raise ValueError("El inicio del período debe preceder al fin.")
        if self.naturaleza not in (None, "real", "sintetico", "desconocido"):
            raise ValueError("Naturaleza de datos inválida.")

    @classmethod
    def from_dates(cls, start: date | None, end: date | None, **dimensions):
        def utc_boundary(day):
            return datetime.combine(day, time.min, timezone.utc) if day else None

        return cls(utc_boundary(start), utc_boundary(end + timedelta(days=1) if end else None),
                   **dimensions)

    def active(self):
        return {key: value for key, value in vars(self).items() if value is not None}

    def for_fields(self, fields):
        return Filters(**{key: value for key, value in self.active().items() if key in fields})


@dataclass(frozen=True)
class QuerySpec:
    engine: str
    id: str
    title: str
    description: str
    filters: frozenset[str]
    parameters: tuple[str, ...] = ()
    unit: str = "Según el resultado"
    max_rows: int = 250

    @property
    def key(self):
        return self.engine, self.id


@dataclass
class QueryResult:
    state: State
    engine: str
    rows: list[dict[str, Any]] = field(default_factory=list)
    columns: tuple[str, ...] = ()
    filters: dict[str, Any] = field(default_factory=dict)
    duration: float = 0
    message: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)
    mode: str = "Conectado"
    total: int | None = None
