"""Teste ponta a ponta do gold: agregacao por janela+zona (ADR 0010) contra o stack real
(Kafka+Spark+MinIO/Iceberg). Marcado `integration` (nao roda no loop rapido). Requer
`docker compose up -d kafka minio spark-master spark-worker-1 spark-worker-2 mc-init` de
pe e as env vars de `.env.example` exportadas no ambiente.
"""

from __future__ import annotations

import json
import os
import random
from datetime import datetime

import pytest
from confluent_kafka import Producer
from pyspark.sql import Row

from streaming_platform.adapters.kafka_publisher import _serialize_position
from streaming_platform.composition import pipeline
from streaming_platform.domain.ais import Coordinate, Mmsi, NavigationStatus, PositionReport

pytestmark = pytest.mark.integration

# Timestamp corrente (nao fixo): o watermark do gold avanca com o eventTimestamp mais
# recente visto no silver inteiro (stream-from-timestamp=0); com ingestion real rodando,
# um timestamp fixo no passado fica "atrasado demais" assim que dado real mais novo
# aparece no mesmo micro-batch, e a linha da janela e descartada pelo watermark.
_WINDOW_TIMESTAMP = datetime.now()


def _random_zone_coordinate(grid_degrees: float) -> Coordinate:
    # Zona aleatoria por execucao: a tabela gold persiste entre runs e agrega o silver
    # inteiro (stream-from-timestamp=0), entao uma zona fixa acumularia dado residual de
    # execucoes anteriores no mesmo (janela, zona). Deslocamento em multiplos da propria
    # grade garante uma celula nova a cada run, dentro dos limites validos de Coordinate.
    cell_offset = random.randint(0, 300)
    return Coordinate(latitude=-24.0 - cell_offset * grid_degrees, longitude=-46.0)


def _make_position(mmsi: int, speed_over_ground: float, coordinate: Coordinate) -> PositionReport:
    return PositionReport(
        mmsi=Mmsi(mmsi),
        coordinate=coordinate,
        speed_over_ground=speed_over_ground,
        course_over_ground=90.0,
        nav_status=NavigationStatus(0),
        timestamp=_WINDOW_TIMESTAMP,
    )


def _produce(producer: Producer, topic: str, position: PositionReport) -> None:
    key = str(position.mmsi.value).encode("utf-8")
    producer.produce(topic, key=key, value=json.dumps(_serialize_position(position)).encode())
    producer.flush(timeout=10)


def test_merge_into_atualiza_janela_em_vez_de_duplicar() -> None:
    topic = os.environ["KAFKA_TOPIC_AIS"]
    gold_table = os.environ.get("GOLD_TABLE", "local.gold.traffic_metrics")
    grid_degrees = float(os.environ.get("ZONE_GRID_DEGREES", "0.1"))

    # MMSIs aleatorios por execucao: mesma razao da zona (evita colisao com dados
    # residuais de outras execucoes).
    first_mmsi = random.randint(100_000_000, 999_999_999)
    second_mmsi = random.randint(100_000_000, 999_999_999)
    zone_coordinate = _random_zone_coordinate(grid_degrees)

    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})

    _produce(producer, topic, _make_position(first_mmsi, 5.0, zone_coordinate))
    pipeline.main(run_once=True)

    spark = pipeline._build_spark_session(cache_enabled=False)
    zone_lat = round(grid_degrees * (zone_coordinate.latitude // grid_degrees), 6)
    zone_lon = round(grid_degrees * (zone_coordinate.longitude // grid_degrees), 6)
    where = f"ABS(zone_latitude - {zone_lat}) < 1e-6 AND ABS(zone_longitude - {zone_lon}) < 1e-6"

    def _row() -> Row:
        rows = spark.sql(f"SELECT * FROM {gold_table} WHERE {where}").collect()
        assert len(rows) == 1, f"esperava 1 linha para a janela/zona, achou {len(rows)}"
        row: Row = rows[0]  # pyspark sem stubs: .collect() resolve para Any.
        return row

    first_row = _row()
    assert first_row.vessel_count == 1
    assert first_row.avg_speed_over_ground == pytest.approx(5.0)

    _produce(producer, topic, _make_position(second_mmsi, 15.0, zone_coordinate))
    pipeline.main(run_once=True)

    second_row = _row()
    assert second_row.vessel_count == 2
    assert second_row.avg_speed_over_ground == pytest.approx(10.0)
    assert second_row.window_start == first_row.window_start
    assert second_row.window_end == first_row.window_end
