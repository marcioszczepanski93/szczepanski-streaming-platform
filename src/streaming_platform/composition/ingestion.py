"""Entrypoint do ingestion adapter: WebSocket aisstream.io -> Kafka (chave = MMSI).

Scaffold: o wiring concreto (cliente WebSocket com reconexao/backpressure -> producer
Kafka) entra na fase MVP. Mantido importavel e tipado para servir de composition root.
"""

from __future__ import annotations


def main() -> None:
    raise NotImplementedError(
        "Ingestion adapter pendente (MVP): cliente WebSocket aisstream.io -> Kafka. "
        "Ver spec.md secao 5 e ADR 0001."
    )


if __name__ == "__main__":
    main()
