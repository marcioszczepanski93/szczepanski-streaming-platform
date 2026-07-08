"""Zona geografica para agregacao gold: grade lat/lon arredondada (ADR 0010).

Nao e a `BoundingBox` da cobertura AIS (ADR 0002) — aquela descreve a area coberta como
um todo; `Zone` particiona o espaco em celulas para agregar densidade/velocidade por
regiao. Sem geometria de poligono nem dataset externo: cada coordenada e arredondada para
o canto inferior da celula que a contem.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from streaming_platform.domain.ais import Coordinate


@dataclass(frozen=True, slots=True)
class Zone:
    """Canto inferior (sudoeste) da celula da grade que contem a coordenada."""

    latitude: float
    longitude: float


def zone_for(coordinate: Coordinate, grid_degrees: float) -> Zone:
    """Arredonda a coordenada para baixo no multiplo de `grid_degrees` mais proximo."""
    if grid_degrees <= 0.0:
        raise ValueError(f"grid_degrees deve ser positivo: {grid_degrees}")
    return Zone(
        latitude=math.floor(coordinate.latitude / grid_degrees) * grid_degrees,
        longitude=math.floor(coordinate.longitude / grid_degrees) * grid_degrees,
    )
