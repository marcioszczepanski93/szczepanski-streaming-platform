"""Testes do backoff exponencial (ADR 0001) — calculo puro, sem I/O."""

from __future__ import annotations

import pytest

from streaming_platform.application.backoff import BackoffPolicy


class TestBackoffPolicy:
    def test_cresce_exponencialmente_ate_o_teto(self) -> None:
        policy = BackoffPolicy(base_seconds=1.0, max_seconds=60.0)

        assert policy.delay_for(0) == 1.0
        assert policy.delay_for(1) == 2.0
        assert policy.delay_for(2) == 4.0
        assert policy.delay_for(3) == 8.0

    def test_satura_no_teto(self) -> None:
        policy = BackoffPolicy(base_seconds=1.0, max_seconds=10.0)

        assert policy.delay_for(10) == 10.0

    def test_rejeita_base_nao_positiva(self) -> None:
        with pytest.raises(ValueError, match="base_seconds"):
            BackoffPolicy(base_seconds=0.0, max_seconds=10.0)

    def test_rejeita_max_menor_que_base(self) -> None:
        with pytest.raises(ValueError, match="max_seconds"):
            BackoffPolicy(base_seconds=10.0, max_seconds=1.0)

    def test_rejeita_attempt_negativo(self) -> None:
        policy = BackoffPolicy(base_seconds=1.0, max_seconds=10.0)
        with pytest.raises(ValueError, match="attempt"):
            policy.delay_for(-1)
