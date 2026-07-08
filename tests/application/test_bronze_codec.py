"""Testes do parser bronze: wire Kafka (produzido por adapters.kafka_publisher) -> BronzeRecord."""

from __future__ import annotations

import json
from datetime import datetime

import pytest

from streaming_platform.adapters.kafka_publisher import (
    _serialize_identity,
    _serialize_position,
)
from streaming_platform.application.bronze_codec import (
    BronzeParseError,
    parse_bronze_record,
    parse_kafka_value,
    parse_position_report,
    parse_vessel_identity,
)
from streaming_platform.domain.ais import (
    Coordinate,
    Mmsi,
    NavigationStatus,
    PositionReport,
    VesselIdentity,
)

_POSITION = PositionReport(
    mmsi=Mmsi(211234560),
    coordinate=Coordinate(latitude=-24.0, longitude=-46.0),
    speed_over_ground=10.5,
    course_over_ground=90.0,
    nav_status=NavigationStatus(0),
    timestamp=datetime(2026, 7, 3, 12, 0, 0),
)

_IDENTITY = VesselIdentity(
    mmsi=Mmsi(211234560),
    imo=9074729,
    name="TEST VESSEL",
    ship_type=70,
)


class TestParseBronzeRecord:
    def test_position_report_valido(self) -> None:
        raw = _serialize_position(_POSITION)
        record = parse_bronze_record(raw)
        assert record.kind == "PositionReport"
        assert record.mmsi == 211234560
        assert record.event_timestamp == _POSITION.timestamp
        assert json.loads(record.payload) == raw

    def test_vessel_identity_valido(self) -> None:
        raw = _serialize_identity(_IDENTITY)
        record = parse_bronze_record(raw)
        assert record.kind == "VesselIdentity"
        assert record.mmsi == 211234560
        assert record.event_timestamp is None
        assert json.loads(record.payload) == raw

    def test_kind_ausente_e_erro(self) -> None:
        with pytest.raises(BronzeParseError, match="kind"):
            parse_bronze_record({})

    def test_kind_desconhecido_e_erro(self) -> None:
        raw = _serialize_position(_POSITION)
        raw["kind"] = "ShipCollisionAlert"
        with pytest.raises(BronzeParseError, match="kind"):
            parse_bronze_record(raw)

    def test_campo_obrigatorio_ausente_e_erro(self) -> None:
        raw = _serialize_position(_POSITION)
        del raw["coordinate"]
        with pytest.raises(BronzeParseError, match="PositionReport"):
            parse_bronze_record(raw)


class TestParsePositionReportAndVesselIdentity:
    """`parse_position_report`/`parse_vessel_identity` reconstroem o value object
    completo (nao so o `BronzeRecord` truncado) — reaproveitados pela silver."""

    def test_parse_position_report_reconstroi_value_object_completo(self) -> None:
        raw = _serialize_position(_POSITION)
        assert parse_position_report(raw) == _POSITION

    def test_parse_vessel_identity_reconstroi_value_object_completo(self) -> None:
        raw = _serialize_identity(_IDENTITY)
        assert parse_vessel_identity(raw) == _IDENTITY


class TestParseKafkaValue:
    def test_decodifica_json_utf8_valido(self) -> None:
        raw = _serialize_identity(_IDENTITY)
        raw_bytes = json.dumps(raw).encode("utf-8")
        record = parse_kafka_value(raw_bytes)
        assert record.mmsi == 211234560

    def test_json_invalido_e_erro(self) -> None:
        with pytest.raises(BronzeParseError, match="JSON"):
            parse_kafka_value(b"not json")
