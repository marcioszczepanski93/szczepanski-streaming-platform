"""Testes do parser aisstream.io -> dominio. Envelopes conforme documentacao oficial."""

from __future__ import annotations

from datetime import datetime

import pytest

from streaming_platform.application.aisstream_codec import (
    AisParseError,
    is_supported,
    message_type,
    parse_position_report,
    parse_ship_static_data,
)

POSITION_REPORT_ENVELOPE = {
    "MessageType": "PositionReport",
    "MetaData": {
        "MMSI": 211234560,
        "ShipName": "TEST VESSEL",
        "time_utc": "2026-07-03 12:00:00.123456789 +0000 UTC",
    },
    "Message": {
        "PositionReport": {
            "Latitude": -24.0,
            "Longitude": -46.0,
            "Sog": 10.5,
            "Cog": 90.0,
            "NavigationalStatus": 0,
        }
    },
}

SHIP_STATIC_DATA_ENVELOPE = {
    "MessageType": "ShipStaticData",
    "MetaData": {"MMSI": 211234560},
    "Message": {
        "ShipStaticData": {
            "ImoNumber": 9074729,
            "Name": "TEST VESSEL  ",
            "Type": 70,
        }
    },
}


class TestMessageType:
    def test_le_o_tipo_do_envelope(self) -> None:
        assert message_type(POSITION_REPORT_ENVELOPE) == "PositionReport"

    def test_envelope_sem_message_type_e_erro(self) -> None:
        with pytest.raises(AisParseError):
            message_type({})

    @pytest.mark.parametrize(
        ("type_name", "expected"),
        [("PositionReport", True), ("ShipStaticData", True), ("SARAircraftPosition", False)],
    )
    def test_is_supported(self, type_name: str, expected: bool) -> None:
        assert is_supported(type_name) is expected


class TestParsePositionReport:
    def test_parseia_envelope_valido(self) -> None:
        report = parse_position_report(POSITION_REPORT_ENVELOPE)

        assert report.mmsi.value == 211234560
        assert report.coordinate.latitude == -24.0
        assert report.coordinate.longitude == -46.0
        assert report.speed_over_ground == 10.5
        assert report.course_over_ground == 90.0
        assert report.nav_status.code == 0
        assert report.timestamp == datetime(2026, 7, 3, 12, 0, 0, 123456)

    def test_cog_sentinela_360_vira_none(self) -> None:
        envelope = {
            "MessageType": "PositionReport",
            "MetaData": {
                "MMSI": 211234560,
                "time_utc": "2026-07-03 12:00:00.123456789 +0000 UTC",
            },
            "Message": {
                "PositionReport": {
                    "Latitude": -24.0,
                    "Longitude": -46.0,
                    "Sog": 10.5,
                    "Cog": 360.0,
                    "NavigationalStatus": 0,
                }
            },
        }
        report = parse_position_report(envelope)
        assert report.course_over_ground is None

    def test_campo_ausente_e_ais_parse_error(self) -> None:
        malformed = {"MetaData": {"MMSI": 1}, "Message": {"PositionReport": {}}}
        with pytest.raises(AisParseError):
            parse_position_report(malformed)

    def test_mmsi_invalido_e_ais_parse_error(self) -> None:
        malformed = {
            "MessageType": "PositionReport",
            "MetaData": {"MMSI": 1, "time_utc": "2026-07-03 12:00:00.123456789 +0000 UTC"},
            "Message": {
                "PositionReport": {
                    "Latitude": -24.0,
                    "Longitude": -46.0,
                    "Sog": 1.0,
                    "Cog": 1.0,
                    "NavigationalStatus": 0,
                }
            },
        }
        with pytest.raises(AisParseError):
            parse_position_report(malformed)


class TestParseShipStaticData:
    def test_parseia_envelope_valido(self) -> None:
        identity = parse_ship_static_data(SHIP_STATIC_DATA_ENVELOPE)

        assert identity.mmsi.value == 211234560
        assert identity.imo == 9074729
        assert identity.name == "TEST VESSEL"
        assert identity.ship_type == 70

    def test_campos_opcionais_ausentes_viram_none(self) -> None:
        envelope = {
            "MetaData": {"MMSI": 211234560},
            "Message": {"ShipStaticData": {}},
        }
        identity = parse_ship_static_data(envelope)

        assert identity.imo is None
        assert identity.name is None
        assert identity.ship_type is None
