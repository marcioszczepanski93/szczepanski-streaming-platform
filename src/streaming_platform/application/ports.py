"""Ports (PEP 544) consumidos pela composition root.

Definidos por tipagem estrutural: os adapters implementam o Protocol sem herdar dele, e os
mocks de teste tambem. Escritas sao idempotentes por contrato (ADR 0008) — a chave de
upsert e responsabilidade do adapter que implementa o port.
"""

from __future__ import annotations

from typing import Protocol

from streaming_platform.domain.detection import DarkShipAlert
from streaming_platform.domain.vessel import VesselState


class VesselStateSink(Protocol):
    """Materializa o estado corrente por MMSI. Upsert idempotente por chave = MMSI."""

    def upsert(self, state: VesselState) -> None: ...


class AlertSink(Protocol):
    """Persiste alertas de navio no escuro. Upsert idempotente por chave deterministica."""

    def upsert(self, alert: DarkShipAlert) -> None: ...
