"""Teste ponta a ponta do pipeline bronze contra o stack real (Kafka+Spark+MinIO/Iceberg).

Marcado `integration`: nao roda no loop rapido (`pytest.ini_options.markers`). Requer
`docker compose up -d kafka minio spark-master spark-worker-1 spark-worker-2 mc-init` de
pe e as env vars de `.env.example` exportadas no ambiente.
"""

from __future__ import annotations

import json
import os
import uuid
from datetime import datetime

import pytest
from confluent_kafka import Producer

from streaming_platform.adapters.kafka_publisher import _serialize_position
from streaming_platform.composition import pipeline
from streaming_platform.domain.ais import Coordinate, Mmsi, NavigationStatus, PositionReport

pytestmark = pytest.mark.integration

_VALID_POSITION = PositionReport(
    mmsi=Mmsi(211234560),
    coordinate=Coordinate(latitude=-24.0, longitude=-46.0),
    speed_over_ground=10.5,
    course_over_ground=90.0,
    nav_status=NavigationStatus(0),
    timestamp=datetime(2026, 7, 3, 12, 0, 0),
)


def test_pipeline_roteia_valido_e_malformado_para_as_tabelas_certas() -> None:
    topic = os.environ["KAFKA_TOPIC_AIS"]
    bronze_table = os.environ.get("BRONZE_TABLE", "local.bronze.ais_raw")
    dead_letter_table = os.environ.get("BRONZE_DEAD_LETTER_TABLE", "local.bronze.ais_dead_letter")
    # Marcador unico por execucao: distingue as linhas deste teste de resíduo de execuções
    # anteriores na mesma tabela Iceberg (as tabelas persistem entre runs).
    run_id = uuid.uuid4().hex

    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    valid_payload = _serialize_position(_VALID_POSITION)
    valid_payload["run_id"] = run_id
    producer.produce(
        topic,
        key=str(_VALID_POSITION.mmsi.value).encode("utf-8"),
        value=json.dumps(valid_payload).encode("utf-8"),
    )
    producer.produce(topic, key=b"malformed", value=f"not json {run_id}".encode())
    producer.flush(timeout=10)

    pipeline.main(run_once=True)

    spark = pipeline._build_spark_session(cache_enabled=False)
    bronze_count = spark.sql(
        f"SELECT * FROM {bronze_table} WHERE payload LIKE '%{run_id}%'"
    ).count()
    dead_letter_count = spark.sql(
        f"SELECT * FROM {dead_letter_table} WHERE CAST(raw_value AS STRING) LIKE '%{run_id}%'"
    ).count()

    assert bronze_count == 1
    assert dead_letter_count == 1
