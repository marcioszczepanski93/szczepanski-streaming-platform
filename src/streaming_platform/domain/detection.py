"""Heuristica de deteccao de "navio no escuro" — nucleo de dominio (ADR 0006).

Logica pura e deterministica: recebe reports e configuracao, decide. O estado por MMSI e
o timer sao mantidos pelo `StatefulProcessor` do Spark (adapter); aqui so vivem as regras
de decisao, testaveis sem cluster (ADR 0009).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from streaming_platform.domain.ais import Coordinate, Mmsi, PositionReport
from streaming_platform.domain.coverage import BoundingBox


@dataclass(frozen=True, slots=True)
class DetectionConfig:
    """Parametros de calibracao da heuristica. Vem de configuracao, nunca hardcoded."""

    coverage: BoundingBox
    min_speed_knots: float
    silence_timeout: timedelta

    def __post_init__(self) -> None:
        if not self.min_speed_knots >= 0.0:
            raise ValueError(f"min_speed_knots invalido (negativo ou NaN): {self.min_speed_knots}")
        if self.silence_timeout <= timedelta(0):
            raise ValueError(f"silence_timeout deve ser positivo: {self.silence_timeout}")


@dataclass(frozen=True, slots=True)
class DarkShipAlert:
    """Alerta emitido quando um navio vigiado silencia. Carrega o ultimo estado conhecido."""

    mmsi: Mmsi
    last_coordinate: Coordinate
    last_seen_at: datetime
    detected_at: datetime


def should_watch(report: PositionReport, config: DetectionConfig) -> bool:
    """Este report deve armar/renovar o timer de vigilancia?

    Condicoes conjuntas (ADR 0006): a embarcacao estava navegando (underway), acima do
    limiar de movimento, e em zona de boa cobertura. Descarta atracado/fundeado/parado e
    posicoes fora da cobertura, onde a lacuna nao seria suspeita.
    """
    return (
        report.nav_status.is_underway
        and report.speed_over_ground >= config.min_speed_knots
        and config.coverage.contains(report.coordinate)
    )


def evaluate_silence(
    last_report: PositionReport,
    expired_at: datetime,
    config: DetectionConfig,
) -> DarkShipAlert | None:
    """O timer expirou sem novo sinal: decidir se emite alerta.

    So alerta se o ultimo report conhecido ainda qualificava como suspeito. Reavaliar aqui
    (em vez de confiar apenas em o timer ter sido armado) mantem a regra explicita e
    testavel, e cobre reprocessamento com configuracao diferente (modelo Kappa, ADR 0003).
    """
    if not should_watch(last_report, config):
        return None
    return DarkShipAlert(
        mmsi=last_report.mmsi,
        last_coordinate=last_report.coordinate,
        last_seen_at=last_report.timestamp,
        detected_at=expired_at,
    )
