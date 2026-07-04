"""Ports do fluxo de ingestao: fonte de mensagens cruas e publicacao no broker (ADR 0001)."""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from typing import Protocol

from streaming_platform.domain.ais import PositionReport, VesselIdentity


class AisEventPublisher(Protocol):
    """Publica eventos AIS no broker, particionados por MMSI (ordem por navio)."""

    def publish_position(self, report: PositionReport) -> None: ...

    def publish_identity(self, identity: VesselIdentity) -> None: ...


class AisMessageSource(Protocol):
    """Abre uma conexao com a fonte AIS e itera mensagens cruas ate ela cair.

    Cada chamada representa uma nova tentativa de conexao; a reconexao em si e
    responsabilidade de quem consome o iterador (`run_ingestion_loop`).
    """

    def __call__(self) -> AsyncIterator[Mapping[str, object]]: ...
