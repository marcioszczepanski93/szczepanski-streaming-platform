"""Adapter Kafka que implementa `AisEventPublisher` (ADR 0001).

Serializa os value objects do dominio para JSON e publica com chave = MMSI, garantindo
ordem por embarcacao e paralelismo entre embarcacoes via particionamento do topico.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from dataclasses import asdict
from typing import Any, Protocol

from streaming_platform.domain.ais import PositionReport, VesselIdentity

logger = logging.getLogger(__name__)


class _KafkaProducerLike(Protocol):
    """Forma minima de `confluent_kafka.Producer` usada por este adapter.

    Tipagem estrutural: permite testar com um fake sem herdar do cliente real nem
    depender de infra em execucao.
    """

    def produce(
        self,
        topic: str,
        *,
        key: bytes,
        value: bytes,
        on_delivery: Callable[[Any, Any], None],
    ) -> None: ...
    def poll(self, timeout: float) -> int: ...


def _log_delivery_failure(err: Any, _msg: Any) -> None:
    # `confluent_kafka.Producer.produce` e assincrono: nao levanta excecao por falha de
    # broker (so por fila local cheia, ver `BufferError` abaixo), entao sem este callback
    # uma falha de entrega (ex.: Kafka fora do ar) fica completamente silenciosa.
    if err is not None:
        logger.warning("falha ao entregar mensagem ao Kafka: %s", err)


class KafkaAisEventPublisher:
    """Implementa `AisEventPublisher` via cliente Kafka (`confluent_kafka.Producer`)."""

    def __init__(self, producer: _KafkaProducerLike, topic: str) -> None:
        self._producer = producer
        self._topic = topic

    def publish_position(self, report: PositionReport) -> None:
        self._produce(key=report.mmsi.value, value=_serialize_position(report))

    def publish_identity(self, identity: VesselIdentity) -> None:
        self._produce(key=identity.mmsi.value, value=_serialize_identity(identity))

    def _produce(self, *, key: int, value: dict[str, Any]) -> None:
        encoded_key = str(key).encode("utf-8")
        encoded_value = json.dumps(value).encode("utf-8")
        try:
            self._producer.produce(
                self._topic,
                key=encoded_key,
                value=encoded_value,
                on_delivery=_log_delivery_failure,
            )
        except BufferError:
            # Fila local do producer cheia (ADR 0001): drenar entregas pendentes antes
            # de tentar de novo, em vez de bloquear indefinidamente o loop de ingestao
            # que le do WebSocket — e o proprio isolamento de backpressure que justifica
            # o Kafka entre a fonte e o processamento.
            self._producer.poll(1.0)
            self._producer.produce(
                self._topic,
                key=encoded_key,
                value=encoded_value,
                on_delivery=_log_delivery_failure,
            )
        self._producer.poll(0)


def _serialize_position(report: PositionReport) -> dict[str, Any]:
    payload = asdict(report)
    payload["kind"] = "PositionReport"
    payload["timestamp"] = report.timestamp.isoformat()
    return payload


def _serialize_identity(identity: VesselIdentity) -> dict[str, Any]:
    payload = asdict(identity)
    payload["kind"] = "VesselIdentity"
    return payload
