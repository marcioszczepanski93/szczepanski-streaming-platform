"""Testes da funcao pura de dispatch do pipeline bronze, isolados de SparkSession."""

from __future__ import annotations

import json
from datetime import datetime

from streaming_platform.adapters.kafka_publisher import _serialize_position
from streaming_platform.composition.pipeline import _classify_kafka_row
from streaming_platform.domain.ais import Coordinate, Mmsi, NavigationStatus, PositionReport

_POSITION = PositionReport(
    mmsi=Mmsi(211234560),
    coordinate=Coordinate(latitude=-24.0, longitude=-46.0),
    speed_over_ground=10.5,
    course_over_ground=90.0,
    nav_status=NavigationStatus(0),
    timestamp=datetime(2026, 7, 3, 12, 0, 0),
)

_KAFKA_TIMESTAMP = datetime(2026, 7, 3, 12, 0, 1)


class TestClassifyKafkaRow:
    def test_payload_valido_vai_para_bronze(self) -> None:
        raw_value = json.dumps(_serialize_position(_POSITION)).encode("utf-8")

        kind, values = _classify_kafka_row(
            raw_value=raw_value,
            key=b"211234560",
            partition=0,
            offset=42,
            kafka_timestamp=_KAFKA_TIMESTAMP,
        )

        assert kind == "bronze"
        assert values == (
            "PositionReport",
            211234560,
            _POSITION.timestamp,
            raw_value.decode("utf-8"),
            0,
            42,
            _KAFKA_TIMESTAMP,
            _KAFKA_TIMESTAMP.date(),
        )

    def test_payload_malformado_vai_para_dead_letter(self) -> None:
        raw_value = b"not json"

        kind, values = _classify_kafka_row(
            raw_value=raw_value,
            key=b"211234560",
            partition=1,
            offset=7,
            kafka_timestamp=_KAFKA_TIMESTAMP,
        )

        assert kind == "dead_letter"
        reason, dead_raw_value, key, partition, offset, kafka_timestamp, ingestion_date = values
        assert isinstance(reason, str)
        assert dead_raw_value == raw_value
        assert key == "211234560"
        assert partition == 1
        assert offset == 7
        assert kafka_timestamp == _KAFKA_TIMESTAMP
        assert ingestion_date == _KAFKA_TIMESTAMP.date()

    def test_key_ausente_vira_none(self) -> None:
        kind, values = _classify_kafka_row(
            raw_value=b"not json",
            key=None,
            partition=0,
            offset=0,
            kafka_timestamp=_KAFKA_TIMESTAMP,
        )

        assert kind == "dead_letter"
        assert values[2] is None
