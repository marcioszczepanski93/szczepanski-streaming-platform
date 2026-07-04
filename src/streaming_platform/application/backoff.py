"""Calculo puro de backoff exponencial para reconexao (ADR 0001).

Sem jitter: o objetivo e um crescimento deterministico e testavel. Jitter e uma
otimizacao de contencao entre multiplos clientes concorrentes, irrelevante aqui (uma
unica conexao com a aisstream.io).
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class BackoffPolicy:
    base_seconds: float
    max_seconds: float

    def __post_init__(self) -> None:
        if self.base_seconds <= 0.0:
            raise ValueError(f"base_seconds deve ser positivo: {self.base_seconds}")
        if self.max_seconds < self.base_seconds:
            raise ValueError("max_seconds deve ser >= base_seconds")

    def delay_for(self, attempt: int) -> float:
        """Atraso (segundos) antes da tentativa `attempt` (0-indexado) de reconexao."""
        if attempt < 0:
            raise ValueError(f"attempt deve ser >= 0: {attempt}")
        grown = self.base_seconds * float(2**attempt)
        return min(grown, self.max_seconds)
