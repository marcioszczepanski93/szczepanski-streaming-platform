"""Zona de cobertura AIS terrestre confiavel.

A heuristica de escuro (ADR 0006) so alerta dentro de uma zona de boa cobertura; fora
dela, a ausencia de sinal e presumida como lacuna de cobertura, nao suspeita. O MVP usa
uma bounding box configuravel (ADR 0002); um poligono mais fino fica para evolucao.
"""

from __future__ import annotations

from dataclasses import dataclass

from streaming_platform.domain.ais import Coordinate


@dataclass(frozen=True, slots=True)
class BoundingBox:
    """Retangulo geografico. Coerente com a BoundingBox exigida pela assinatura aisstream."""

    min_latitude: float
    min_longitude: float
    max_latitude: float
    max_longitude: float

    def __post_init__(self) -> None:
        if self.min_latitude > self.max_latitude:
            raise ValueError("min_latitude maior que max_latitude")
        if self.min_longitude > self.max_longitude:
            raise ValueError("min_longitude maior que max_longitude")

    def contains(self, coordinate: Coordinate) -> bool:
        return (
            self.min_latitude <= coordinate.latitude <= self.max_latitude
            and self.min_longitude <= coordinate.longitude <= self.max_longitude
        )
