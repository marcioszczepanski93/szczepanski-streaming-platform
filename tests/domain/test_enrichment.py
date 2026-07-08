"""Testes da transicao pura de enriquecimento estatico (ADR 0007)."""

from __future__ import annotations

from streaming_platform.domain.ais import Mmsi, VesselIdentity
from streaming_platform.domain.enrichment import enrich_position

from .conftest import make_report

_IDENTITY = VesselIdentity(mmsi=Mmsi(211234560), imo=9074729, name="TEST VESSEL", ship_type=70)


class TestEnrichPosition:
    def test_sem_identidade_conhecida_emite_estado_com_identidade_none(self) -> None:
        report = make_report()

        state = enrich_position(None, report)

        assert state.last_report == report
        assert state.identity is None
        assert state.has_identity is False

    def test_com_identidade_conhecida_emite_estado_enriquecido(self) -> None:
        report = make_report()

        state = enrich_position(_IDENTITY, report)

        assert state.last_report == report
        assert state.identity == _IDENTITY
        assert state.has_identity is True

    def test_estado_sempre_reflete_a_posicao_recebida_nesta_chamada(self) -> None:
        first = make_report(speed_over_ground=5.0)
        second = make_report(speed_over_ground=12.0)

        first_state = enrich_position(_IDENTITY, first)
        second_state = enrich_position(_IDENTITY, second)

        assert first_state.last_report is first
        assert second_state.last_report is second
