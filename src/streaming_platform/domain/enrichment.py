"""Enriquecimento estatico de posicao com identidade (ADR 0007).

Transicao de estado pura do `StatefulProcessor` de silver (`composition.pipeline`): dado
o `PositionReport` recem-chegado e a `VesselIdentity` mais recente conhecida daquele MMSI
(ou `None`, se a estatica ainda nao chegou), produz o `VesselState` a emitir. O
`StatefulProcessor` guarda e recupera a identidade por MMSI; esta funcao nao sabe nada de
Spark, estado ou TTL (ADR 0009).
"""

from __future__ import annotations

from streaming_platform.domain.ais import PositionReport, VesselIdentity
from streaming_platform.domain.vessel import VesselState


def enrich_position(identity: VesselIdentity | None, report: PositionReport) -> VesselState:
    """Combina a posicao com a identidade corrente do MMSI (`None` se ainda desconhecida)."""
    return VesselState(last_report=report, identity=identity)
