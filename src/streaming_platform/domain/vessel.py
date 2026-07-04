"""Estado corrente de uma embarcacao — o que o serving (PostgreSQL) materializa por MMSI.

Resultado do enriquecimento (ADR 0007): ultima posicao dinamica combinada com a identidade
estatica mais recente conhecida. A identidade pode ser desconhecida se a estatica ainda nao
chegou; nesse caso os campos ficam None e sao reconciliados quando ela chegar.
"""

from __future__ import annotations

from dataclasses import dataclass

from streaming_platform.domain.ais import PositionReport, VesselIdentity


@dataclass(frozen=True, slots=True)
class VesselState:
    """Snapshot corrente por MMSI (chave de upsert idempotente no serving, ADR 0008)."""

    last_report: PositionReport
    identity: VesselIdentity | None

    @property
    def has_identity(self) -> bool:
        return self.identity is not None
