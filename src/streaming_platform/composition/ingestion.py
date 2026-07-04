"""Entrypoint do ingestion adapter: WebSocket aisstream.io -> Kafka (chave = MMSI).

Composition root (ADR 0009): instancia os adapters concretos (cliente WebSocket,
producer Kafka) e cablea o caso de uso `run_ingestion_loop` (application), que nao
conhece nenhum deles diretamente — so os ports `AisMessageSource`/`AisEventPublisher`.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import AsyncIterator

from confluent_kafka import Producer

from streaming_platform.adapters.aisstream_client import AisStreamSubscription, stream_messages
from streaming_platform.adapters.kafka_publisher import KafkaAisEventPublisher
from streaming_platform.application.backoff import BackoffPolicy
from streaming_platform.application.ingestion import run_ingestion_loop
from streaming_platform.domain.coverage import BoundingBox


def _bounding_box_from_env(value: str) -> BoundingBox:
    min_lat, min_lon, max_lat, max_lon = (float(part) for part in value.split(","))
    return BoundingBox(min_lat, min_lon, max_lat, max_lon)


def main() -> None:
    logging.basicConfig(level=logging.INFO)

    subscription = AisStreamSubscription(
        api_key=os.environ["AISSTREAM_API_KEY"],
        bounding_box=_bounding_box_from_env(os.environ["AIS_BOUNDING_BOX"]),
    )

    def message_source() -> AsyncIterator[dict[str, object]]:
        return stream_messages(subscription)

    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    publisher = KafkaAisEventPublisher(
        producer=producer,
        topic=os.environ.get("KAFKA_TOPIC_AIS", "ais.raw"),
    )
    backoff = BackoffPolicy(base_seconds=1.0, max_seconds=60.0)

    asyncio.run(run_ingestion_loop(message_source, publisher, backoff))


if __name__ == "__main__":
    main()
