"""Teste ponta a ponta do silver: bronze -> enriquecimento estatico (ADR 0007) contra o
stack real (Kafka+Spark+MinIO/Iceberg). Marcado `integration` (nao roda no loop rapido).
Requer `docker compose up -d kafka minio spark-master spark-worker-1 spark-worker-2
mc-init` de pe e as env vars de `.env.example` exportadas no ambiente.
"""

from __future__ import annotations

import json
import os
import random
from datetime import datetime

import pytest
from confluent_kafka import Producer

from streaming_platform.adapters.kafka_publisher import _serialize_identity, _serialize_position
from streaming_platform.composition import pipeline
from streaming_platform.domain.ais import (
    Coordinate,
    Mmsi,
    NavigationStatus,
    PositionReport,
    VesselIdentity,
)

pytestmark = pytest.mark.integration


def _make_position(mmsi: int, speed_over_ground: float) -> PositionReport:
    return PositionReport(
        mmsi=Mmsi(mmsi),
        coordinate=Coordinate(latitude=-24.0, longitude=-46.0),
        speed_over_ground=speed_over_ground,
        course_over_ground=90.0,
        nav_status=NavigationStatus(0),
        timestamp=datetime(2026, 7, 3, 12, 0, 0),
    )


def test_posicao_antes_e_depois_da_estatica_reflete_enriquecimento() -> None:
    # MMSI aleatorio por execucao: evita colisao com estado de identidade residual de
    # outras execucoes do teste na mesma tabela/checkpoint.
    mmsi = random.randint(100_000_000, 999_999_999)
    topic = os.environ["KAFKA_TOPIC_AIS"]
    silver_table = os.environ.get("SILVER_TABLE", "local.silver.vessel_position")

    identity = VesselIdentity(mmsi=Mmsi(mmsi), imo=9074729, name="TEST VESSEL", ship_type=70)
    before = _make_position(mmsi, speed_over_ground=5.0)
    after = _make_position(mmsi, speed_over_ground=12.0)

    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    key = str(mmsi).encode("utf-8")
    producer.produce(topic, key=key, value=json.dumps(_serialize_position(before)).encode())
    producer.produce(topic, key=key, value=json.dumps(_serialize_identity(identity)).encode())
    producer.produce(topic, key=key, value=json.dumps(_serialize_position(after)).encode())
    producer.flush(timeout=10)

    pipeline.main(run_once=True)

    spark = pipeline._build_spark_session(cache_enabled=False)
    rows = spark.sql(
        f"SELECT * FROM {silver_table} WHERE mmsi = {mmsi} ORDER BY speed_over_ground"
    ).collect()

    assert len(rows) == 2
    before_row, after_row = rows
    assert before_row.has_identity is False
    assert before_row.imo is None
    assert after_row.has_identity is True
    assert after_row.imo == identity.imo
    assert after_row.vessel_name == identity.name
    assert after_row.ship_type == identity.ship_type
