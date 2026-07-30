"""Testes da heuristica de navio no escuro (ADR 0006) — dominio puro, sem cluster."""

from __future__ import annotations

from datetime import timedelta

import pytest

from streaming_platform.domain.detection import evaluate_silence, should_watch

from .conftest import CONFIG, INSIDE, NOW, OFFSHORE, make_report


class TestShouldWatch:
    def test_navegando_em_cobertura_e_acima_do_limiar_vigia(self) -> None:
        assert should_watch(make_report(), CONFIG) is True

    def test_fora_da_cobertura_nao_vigia(self) -> None:
        # Lacuna em mar aberto e presumida de cobertura, nao suspeita.
        assert should_watch(make_report(coordinate=OFFSHORE), CONFIG) is False

    def test_atracado_nao_vigia(self) -> None:
        # nav status 5 = moored: nao esta navegando.
        assert should_watch(make_report(nav_status_code=5), CONFIG) is False

    def test_abaixo_do_limiar_de_velocidade_nao_vigia(self) -> None:
        assert should_watch(make_report(speed_over_ground=0.5), CONFIG) is False


class TestEvaluateSilence:
    def test_silencio_de_navio_vigiado_gera_alerta(self) -> None:
        last = make_report()
        expired_at = NOW + timedelta(minutes=15)

        alert = evaluate_silence(last, expired_at, CONFIG)

        assert alert is not None
        assert alert.mmsi == last.mmsi
        assert alert.last_coordinate == INSIDE
        assert alert.last_seen_at == NOW
        assert alert.detected_at == expired_at

    def test_silencio_fora_da_cobertura_nao_gera_alerta(self) -> None:
        last = make_report(coordinate=OFFSHORE)
        assert evaluate_silence(last, NOW + timedelta(minutes=15), CONFIG) is None

    def test_silencio_de_navio_atracado_nao_gera_alerta(self) -> None:
        last = make_report(nav_status_code=1)  # at anchor
        assert evaluate_silence(last, NOW + timedelta(minutes=15), CONFIG) is None


class TestDetectionConfig:
    def test_timeout_nao_positivo_e_rejeitado(self) -> None:
        from streaming_platform.domain.coverage import BoundingBox
        from streaming_platform.domain.detection import DetectionConfig

        with pytest.raises(ValueError, match="silence_timeout"):
            DetectionConfig(
                coverage=BoundingBox(-34.0, -54.0, -5.0, -32.0),
                min_speed_knots=1.0,
                silence_timeout=timedelta(0),
            )

    def test_min_speed_knots_nan_e_rejeitado(self) -> None:
        from math import nan

        from streaming_platform.domain.coverage import BoundingBox
        from streaming_platform.domain.detection import DetectionConfig

        # NaN < 0.0 e False em Python; uma checagem ingenua deixaria passar.
        with pytest.raises(ValueError, match="min_speed_knots"):
            DetectionConfig(
                coverage=BoundingBox(-34.0, -54.0, -5.0, -32.0),
                min_speed_knots=nan,
                silence_timeout=timedelta(minutes=15),
            )
