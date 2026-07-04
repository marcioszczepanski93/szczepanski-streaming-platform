"""Testes dos value objects AIS: validacao e semantica de underway."""

from __future__ import annotations

import pytest

from streaming_platform.domain.ais import (
    Coordinate,
    Mmsi,
    NavigationStatus,
    PositionReport,
)

from .conftest import NOW


class TestMmsi:
    def test_aceita_9_digitos(self) -> None:
        assert Mmsi(211234560).value == 211234560

    @pytest.mark.parametrize("value", [99_999_999, 1_000_000_000, 0, -1])
    def test_rejeita_fora_de_9_digitos(self, value: int) -> None:
        with pytest.raises(ValueError, match="MMSI"):
            Mmsi(value)


class TestCoordinate:
    @pytest.mark.parametrize(
        ("lat", "lon"),
        [(-91.0, 0.0), (91.0, 0.0), (0.0, -181.0), (0.0, 181.0)],
    )
    def test_rejeita_fora_dos_limites(self, lat: float, lon: float) -> None:
        with pytest.raises(ValueError):
            Coordinate(latitude=lat, longitude=lon)


class TestNavigationStatus:
    @pytest.mark.parametrize(("code", "underway"), [(0, True), (8, True), (1, False), (5, False)])
    def test_is_underway(self, code: int, underway: bool) -> None:
        assert NavigationStatus(code).is_underway is underway

    def test_rejeita_codigo_invalido(self) -> None:
        with pytest.raises(ValueError):
            NavigationStatus(16)


class TestPositionReport:
    def test_rejeita_cog_fora_do_intervalo(self) -> None:
        with pytest.raises(ValueError, match="COG"):
            PositionReport(
                mmsi=Mmsi(211234560),
                coordinate=Coordinate(0.0, 0.0),
                speed_over_ground=1.0,
                course_over_ground=360.0,
                nav_status=NavigationStatus(0),
                timestamp=NOW,
            )

    def test_aceita_cog_none_como_rumo_indisponivel(self) -> None:
        report = PositionReport(
            mmsi=Mmsi(211234560),
            coordinate=Coordinate(0.0, 0.0),
            speed_over_ground=1.0,
            course_over_ground=None,
            nav_status=NavigationStatus(0),
            timestamp=NOW,
        )
        assert report.course_over_ground is None
