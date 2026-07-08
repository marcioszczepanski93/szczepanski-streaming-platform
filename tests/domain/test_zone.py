"""Testes da grade geografica de zonas (ADR 0010)."""

from __future__ import annotations

import pytest

from streaming_platform.domain.ais import Coordinate
from streaming_platform.domain.zone import zone_for


class TestZoneFor:
    def test_coordenada_positiva_arredonda_para_baixo(self) -> None:
        zone = zone_for(Coordinate(latitude=23.47, longitude=46.23), grid_degrees=0.1)
        assert zone.latitude == pytest.approx(23.4)
        assert zone.longitude == pytest.approx(46.2)

    def test_coordenada_negativa_arredonda_para_baixo(self) -> None:
        # floor de negativo vai para o lado mais negativo (-24.0 -> celula -24.0, nao -23.9).
        zone = zone_for(Coordinate(latitude=-23.47, longitude=-46.23), grid_degrees=0.1)
        assert zone.latitude == pytest.approx(-23.5)
        assert zone.longitude == pytest.approx(-46.3)

    def test_duas_coordenadas_na_mesma_celula_dao_a_mesma_zona(self) -> None:
        a = zone_for(Coordinate(latitude=-24.01, longitude=-46.01), grid_degrees=0.1)
        b = zone_for(Coordinate(latitude=-24.09, longitude=-46.09), grid_degrees=0.1)
        assert a == b

    def test_coordenadas_em_celulas_diferentes_dao_zonas_diferentes(self) -> None:
        a = zone_for(Coordinate(latitude=-24.01, longitude=-46.01), grid_degrees=0.1)
        b = zone_for(Coordinate(latitude=-24.11, longitude=-46.01), grid_degrees=0.1)
        assert a != b

    def test_grid_degrees_nao_positivo_e_erro(self) -> None:
        with pytest.raises(ValueError, match="grid_degrees"):
            zone_for(Coordinate(latitude=0.0, longitude=0.0), grid_degrees=0.0)
