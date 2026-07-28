"""Ports (PEP 544) consumidos pela composition root.

Definidos por tipagem estrutural: os adapters implementam o Protocol sem herdar dele, e os
mocks de teste tambem. Escritas sao em lote (por micro-batch) e idempotentes por contrato
(ADR 0008) — a chave de upsert e responsabilidade do adapter que implementa o port.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

from streaming_platform.domain.detection import DarkShipAlert
from streaming_platform.domain.vessel import VesselState

if TYPE_CHECKING:
    from collections.abc import Sequence


class VesselStateSink(Protocol):
    """Materializa o estado corrente por MMSI. Upsert em lote, idempotente por chave = MMSI."""

    def upsert_many(self, states: Sequence[VesselState]) -> None: ...


class AlertSink(Protocol):
    """Persiste alertas de navio no escuro. Upsert em lote, idempotente por chave
    deterministica."""

    def upsert_many(self, alerts: Sequence[DarkShipAlert]) -> None: ...
