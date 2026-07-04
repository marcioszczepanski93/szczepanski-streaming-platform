"""Entrypoint do job Spark Structured Streaming: Kafka -> bronze/silver/gold + stateful.

Scaffold: o wiring concreto (SparkSession, readStream do Kafka, camadas Iceberg,
transformWithState invocando `domain.detection`, sinks idempotentes) entra na fase MVP.
Mantido importavel e tipado para servir de composition root.
"""

from __future__ import annotations


def main() -> None:
    raise NotImplementedError(
        "Pipeline de streaming pendente (MVP): Kafka -> bronze/silver -> transformWithState "
        "(navio no escuro) -> PostgreSQL. Ver spec.md secoes 6-7 e ADRs 0005/0008/0009."
    )


if __name__ == "__main__":
    main()
