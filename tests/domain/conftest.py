"""Fixtures e construtores do dominio para os testes (sem infra)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from streaming_platform.domain.ais import (
    Coordinate,
    Mmsi,
    NavigationStatus,
    PositionReport,
)
from streaming_platform.domain.coverage import BoundingBox
from streaming_platform.domain.detection import DetectionConfig

# Bounding box costeira de exemplo (ADR 0002) — um retangulo no Atlantico Sul.
COASTAL_BOX = BoundingBox(
    min_latitude=-34.0,
    min_longitude=-54.0,
    max_latitude=-5.0,
    max_longitude=-32.0,
)

# Coordenada dentro da box (proxima ao litoral de Santos).
INSIDE = Coordinate(latitude=-24.0, longitude=-46.0)
# Coordenada fora da box (mar aberto, sem cobertura).
OFFSHORE = Coordinate(latitude=-24.0, longitude=-20.0)

NOW = datetime(2026, 7, 3, 12, 0, 0, tzinfo=UTC)

CONFIG = DetectionConfig(
    coverage=COASTAL_BOX,
    min_speed_knots=1.0,
    silence_timeout=timedelta(minutes=15),
)


def make_report(
    *,
    coordinate: Coordinate = INSIDE,
    speed_over_ground: float = 10.0,
    nav_status_code: int = 0,  # under way using engine
    timestamp: datetime = NOW,
) -> PositionReport:
    return PositionReport(
        mmsi=Mmsi(211234560),
        coordinate=coordinate,
        speed_over_ground=speed_over_ground,
        course_over_ground=90.0,
        nav_status=NavigationStatus(nav_status_code),
        timestamp=timestamp,
    )
