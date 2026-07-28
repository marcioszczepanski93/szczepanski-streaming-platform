"""Teste ponta a ponta da deteccao de navio no escuro: bronze -> silver -> deteccao
stateful (ADR 0005/0006) -> PostgreSQL, contra o stack real (Kafka+Spark+MinIO/Iceberg+
Postgres). Marcado `integration` (nao roda no loop rapido).

Nota (spec.md criterio de aceite #3 fala em testar via State Data Source do Spark): nao
ha precedente disso no repo e a API e pouco documentada; este teste segue o mesmo padrao
de integracao ponta a ponta ja usado para bronze/silver/gold: roda a query de deteccao em
modo continuo e faz *polling* no Postgres ate o alerta aparecer, em vez de assumir um
intervalo fixo entre micro-batches — o overhead de `transformWithStateInPandas`
(RocksDB, worker Python) observado neste ambiente chega a ~70s entre batches vazios, bem
maior que o timeout de silencio configurado.
"""

from __future__ import annotations

import json
import os
import random
import time
from datetime import datetime, timedelta

import psycopg
import pytest
from confluent_kafka import Producer

from streaming_platform.adapters.kafka_publisher import _serialize_position
from streaming_platform.composition import pipeline
from streaming_platform.domain.ais import Coordinate, Mmsi, NavigationStatus, PositionReport
from streaming_platform.domain.coverage import BoundingBox
from streaming_platform.domain.detection import DetectionConfig

pytestmark = pytest.mark.integration

_SILENCE_TIMEOUT_MS = 2_000
_POLL_TIMEOUT_SECONDS = 240
_POLL_INTERVAL_SECONDS = 5


def _make_position(mmsi: int) -> PositionReport:
    return PositionReport(
        mmsi=Mmsi(mmsi),
        coordinate=Coordinate(latitude=-24.0, longitude=-46.0),
        speed_over_ground=8.0,
        course_over_ground=90.0,
        nav_status=NavigationStatus(0),
        timestamp=datetime.now(),
    )


def test_navio_vigiado_que_silencia_gera_alerta() -> None:
    mmsi = random.randint(100_000_000, 999_999_999)
    topic = os.environ["KAFKA_TOPIC_AIS"]
    postgres_dsn = os.environ["POSTGRES_DSN"]

    position = _make_position(mmsi)
    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    producer.produce(
        topic, key=str(mmsi).encode(), value=json.dumps(_serialize_position(position)).encode()
    )
    producer.flush(timeout=10)

    # bronze -> silver: a posicao precisa estar no silver antes da deteccao le-lo.
    pipeline.main(run_once=True)

    spark = pipeline._build_spark_session(cache_enabled=False)
    silver_table = os.environ.get("SILVER_TABLE", "local.silver.vessel_position")
    detection_config = DetectionConfig(
        coverage=BoundingBox(-34.0, -54.0, -5.0, -32.0),
        min_speed_knots=1.0,
        silence_timeout=timedelta(milliseconds=_SILENCE_TIMEOUT_MS),
    )

    # Trigger continuo (nao `run_once`/`availableNow`): timers de ProcessingTime so sao
    # reavaliados em micro-batches subsequentes, e o Spark nao dispara um micro-batch
    # vazio so para checar timers quando `availableNow` nao tem dado novo a processar —
    # entao um `run_once` isolado nunca expiraria o timer. Em producao (modo continuo,
    # `main(run_once=False)`) isso nao e problema: o trigger roda periodicamente mesmo
    # sem dado novo.
    query = pipeline._build_detection_query(
        spark,
        silver_table,
        os.environ["DETECTION_CHECKPOINT_LOCATION"],
        detection_config,
        _SILENCE_TIMEOUT_MS,
        postgres_dsn,
        run_once=False,
    )
    try:
        query.processAllAvailable()  # consome a posicao, arma o timer.

        deadline = time.monotonic() + _POLL_TIMEOUT_SECONDS
        alert_found = False
        with psycopg.connect(postgres_dsn) as connection:
            while time.monotonic() < deadline:
                query.processAllAvailable()  # reavalia timers a cada rodada de polling.
                with connection.cursor() as cursor:
                    cursor.execute("SELECT mmsi FROM dark_ship_alerts WHERE mmsi = %s", (mmsi,))
                    if cursor.fetchone() is not None:
                        alert_found = True
                        break
                time.sleep(_POLL_INTERVAL_SECONDS)
    finally:
        query.stop()

    assert alert_found, f"nenhum alerta gravado para mmsi={mmsi} em {_POLL_TIMEOUT_SECONDS}s"
