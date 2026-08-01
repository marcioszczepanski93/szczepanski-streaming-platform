"""Testes do publisher Kafka com um fake estrutural (sem broker real)."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import pytest

from streaming_platform.adapters.kafka_publisher import KafkaAisEventPublisher
from streaming_platform.domain.ais import (
    Coordinate,
    Mmsi,
    NavigationStatus,
    PositionReport,
    VesselIdentity,
)

TOPIC = "ais.raw"


@dataclass
class FakeKafkaProducer:
    """Implementa a forma de `confluent_kafka.Producer` usada pelo adapter, por tipagem
    estrutural (sem herdar do cliente real)."""

    produced: list[tuple[str, bytes, bytes]] = field(default_factory=list)
    poll_calls: int = 0
    on_delivery_callbacks: list[Callable[[Any, Any], None]] = field(default_factory=list)

    def produce(
        self,
        topic: str,
        *,
        key: bytes,
        value: bytes,
        on_delivery: Callable[[Any, Any], None],
    ) -> None:
        self.produced.append((topic, key, value))
        self.on_delivery_callbacks.append(on_delivery)

    def poll(self, timeout: float) -> int:
        self.poll_calls += 1
        return 0


def make_report() -> PositionReport:
    return PositionReport(
        mmsi=Mmsi(211234560),
        coordinate=Coordinate(-24.0, -46.0),
        speed_over_ground=10.0,
        course_over_ground=90.0,
        nav_status=NavigationStatus(0),
        timestamp=datetime(2026, 7, 3, 12, 0, 0, tzinfo=UTC),
    )


class TestKafkaAisEventPublisher:
    def test_publish_position_usa_mmsi_como_chave(self) -> None:
        producer = FakeKafkaProducer()
        publisher = KafkaAisEventPublisher(producer, TOPIC)

        publisher.publish_position(make_report())

        assert len(producer.produced) == 1
        topic, key, value = producer.produced[0]
        assert topic == TOPIC
        assert key == b"211234560"
        payload = json.loads(value)
        assert payload["kind"] == "PositionReport"
        assert payload["mmsi"] == {"value": 211234560}

    def test_publish_identity_usa_mmsi_como_chave(self) -> None:
        producer = FakeKafkaProducer()
        publisher = KafkaAisEventPublisher(producer, TOPIC)
        identity = VesselIdentity(mmsi=Mmsi(211234560), imo=9074729, name="TEST", ship_type=70)

        publisher.publish_identity(identity)

        topic, key, value = producer.produced[0]
        assert key == b"211234560"
        payload = json.loads(value)
        assert payload["kind"] == "VesselIdentity"
        assert payload["name"] == "TEST"

    def test_produce_dispara_poll_nao_bloqueante(self) -> None:
        producer = FakeKafkaProducer()
        publisher = KafkaAisEventPublisher(producer, TOPIC)

        publisher.publish_position(make_report())

        assert producer.poll_calls == 1

    def test_falha_de_entrega_e_logada_via_callback(self, caplog: pytest.LogCaptureFixture) -> None:
        producer = FakeKafkaProducer()
        publisher = KafkaAisEventPublisher(producer, TOPIC)
        publisher.publish_position(make_report())
        on_delivery = producer.on_delivery_callbacks[0]

        with caplog.at_level(logging.WARNING):
            on_delivery(RuntimeError("broker indisponivel"), None)

        assert "falha ao entregar mensagem ao Kafka" in caplog.text

    def test_entrega_bem_sucedida_nao_loga_nada(self, caplog: pytest.LogCaptureFixture) -> None:
        producer = FakeKafkaProducer()
        publisher = KafkaAisEventPublisher(producer, TOPIC)
        publisher.publish_position(make_report())
        on_delivery = producer.on_delivery_callbacks[0]

        with caplog.at_level(logging.WARNING):
            on_delivery(None, "msg-entregue")

        assert caplog.text == ""
