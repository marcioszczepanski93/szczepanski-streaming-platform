"""Value objects do dominio AIS.

Modelam as duas mensagens relevantes (posicao dinamica e identidade estatica) como
dataclasses frozen auto-validadas. Nenhum tipo do PySpark ou do broker entra aqui: a
serializacao de/para Row e responsabilidade dos adapters (ADR 0009).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

# Codigos de status de navegacao AIS que representam "em navegacao". 0 = under way using
# engine; 8 = under way sailing. Os demais (fundeado, atracado, encalhado, ...) nao contam
# como navegando para a heuristica de escuro (ADR 0006).
_UNDERWAY_STATUS_CODES: frozenset[int] = frozenset({0, 8})

# MMSI e um identificador de 9 digitos (Maritime Mobile Service Identity).
_MMSI_MIN = 100_000_000
_MMSI_MAX = 999_999_999


@dataclass(frozen=True, slots=True)
class Mmsi:
    """Identificador unico da embarcacao — chave de particionamento e de estado."""

    value: int

    def __post_init__(self) -> None:
        if not _MMSI_MIN <= self.value <= _MMSI_MAX:
            raise ValueError(f"MMSI fora do intervalo de 9 digitos: {self.value}")


@dataclass(frozen=True, slots=True)
class Coordinate:
    """Posicao geografica em graus decimais (WGS84)."""

    latitude: float
    longitude: float

    def __post_init__(self) -> None:
        if not -90.0 <= self.latitude <= 90.0:
            raise ValueError(f"latitude fora de [-90, 90]: {self.latitude}")
        if not -180.0 <= self.longitude <= 180.0:
            raise ValueError(f"longitude fora de [-180, 180]: {self.longitude}")


@dataclass(frozen=True, slots=True)
class NavigationStatus:
    """Status de navegacao AIS (codigo 0..15)."""

    code: int

    def __post_init__(self) -> None:
        if not 0 <= self.code <= 15:
            raise ValueError(f"status de navegacao AIS invalido: {self.code}")

    @property
    def is_underway(self) -> bool:
        return self.code in _UNDERWAY_STATUS_CODES


@dataclass(frozen=True, slots=True)
class PositionReport:
    """Mensagem dinamica: onde a embarcacao esta e como se move, num instante (event-time)."""

    mmsi: Mmsi
    coordinate: Coordinate
    speed_over_ground: float  # nos (knots)
    # graus; None = rumo indisponivel. O AIS usa 360.0 como sentinela de "indisponivel"
    # no wire format — o codec (application.aisstream_codec) traduz isso para None antes
    # de construir o value object; aqui so o angulo real ou a ausencia dele sao validos.
    course_over_ground: float | None
    nav_status: NavigationStatus
    timestamp: datetime

    def __post_init__(self) -> None:
        if self.speed_over_ground < 0.0:
            raise ValueError(f"SOG negativo: {self.speed_over_ground}")
        if self.course_over_ground is not None and not 0.0 <= self.course_over_ground < 360.0:
            raise ValueError(f"COG fora de [0, 360): {self.course_over_ground}")


@dataclass(frozen=True, slots=True)
class VesselIdentity:
    """Mensagem estatica: identidade da embarcacao. Chega assincrona (ADR 0007)."""

    mmsi: Mmsi
    imo: int | None
    name: str | None
    ship_type: int | None
