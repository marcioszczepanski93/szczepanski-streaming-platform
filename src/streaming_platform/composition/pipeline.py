"""Entrypoint do job Spark Structured Streaming: Kafka -> bronze -> silver -> gold.

Composition root: unico modulo do projeto que importa pyspark diretamente (regra
hexagonal, ADR 0009).

- **Bronze**: le `ais.raw` do Kafka, aplica `application.bronze_codec` linha a linha via
  `foreachBatch` e escreve em duas tabelas Iceberg: bronze valido e dead-letter.
  `foreachBatch` (nao UDF) porque o roteamento para dois sinks a partir de uma unica
  leitura do micro-batch e natural aqui e evita ler o topico duas vezes.
- **Silver**: le o bronze Iceberg como streaming source (nao o Kafka de novo), remove
  repeticoes dentro do watermark, e enriquece cada `PositionReport` com a
  `VesselIdentity` mais recente conhecida daquele MMSI via `transformWithStateInPandas`
  (ADR 0005/0007) — o `StatefulProcessor` so guarda a identidade corrente por MMSI e
  delega a transicao a `domain.enrichment.enrich_position` (nucleo puro, ADR 0009).
- **Gold**: le o silver Iceberg como streaming source, agrega por janela tumbling de
  event-time e zona geografica (`domain.zone.zone_for`, ADR 0010) — densidade de trafego
  (MMSIs distintos) e velocidade media, numa unica agregacao. `outputMode="update"`
  reemite o mesmo `(janela, zona)` conforme mais dados chegam dentro do watermark; o
  sink faz `MERGE INTO` (upsert por chave), nao `append`, para nao duplicar a linha da
  janela a cada micro-batch.

A deteccao stateful de navio no escuro fica para a fatia seguinte (spec.md secao 6;
ADRs 0005/0006/0008). "Aproximacoes de porto" (tambem spec.md secao 6) fica fora do
gold ate existir um dataset de portos brasileiros (ver ADR 0010).
"""

from __future__ import annotations

import json
import os
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.stateful_processor import StatefulProcessor, StatefulProcessorHandle
from pyspark.sql.types import DoubleType, StructField, StructType

from streaming_platform.application.bronze_codec import (
    BronzeParseError,
    parse_kafka_value,
    parse_position_report,
    parse_vessel_identity,
)
from streaming_platform.domain.ais import Coordinate, Mmsi, VesselIdentity
from streaming_platform.domain.enrichment import enrich_position
from streaming_platform.domain.zone import zone_for

if TYPE_CHECKING:
    from collections.abc import Iterator

    from pyspark.sql import DataFrame
    from pyspark.sql.streaming.stateful_processor import TimerValues

_ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.2"
_HADOOP_AWS_PACKAGE = "org.apache.hadoop:hadoop-aws:3.4.1"
_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0"

_IDENTITY_STATE_SCHEMA = "imo BIGINT, name STRING, ship_type INT"
_SILVER_OUTPUT_SCHEMA = (
    "mmsi BIGINT, latitude DOUBLE, longitude DOUBLE, speed_over_ground DOUBLE, "
    "course_over_ground DOUBLE, nav_status_code INT, is_underway BOOLEAN, "
    "event_timestamp TIMESTAMP, imo BIGINT, vessel_name STRING, ship_type INT, "
    "has_identity BOOLEAN, kafka_timestamp TIMESTAMP, ingestion_date DATE"
)
_ZONE_STRUCT_SCHEMA = StructType(
    [
        StructField("zone_latitude", DoubleType()),
        StructField("zone_longitude", DoubleType()),
    ]
)


def _build_spark_session() -> SparkSession:
    """Configura o catalogo Iceberg tipo `hadoop` (sem servico de catalogo adicional) e o
    acesso S3A ao MinIO, tudo a partir de env vars — nenhum catalogo Iceberg existia no
    repo antes desta fatia.
    """
    catalog_name = os.environ.get("ICEBERG_CATALOG_NAME", "local")
    warehouse = os.environ["ICEBERG_WAREHOUSE"]
    minio_endpoint = os.environ["MINIO_ENDPOINT"]
    minio_user = os.environ["MINIO_ROOT_USER"]
    minio_password = os.environ["MINIO_ROOT_PASSWORD"]

    return (
        SparkSession.builder.appName("streaming-platform-bronze")
        .config("spark.jars.packages", f"{_ICEBERG_PACKAGE},{_HADOOP_AWS_PACKAGE},{_KAFKA_PACKAGE}")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        # transformWithStateInPandas (silver) exige RocksDB como state store provider.
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .config(f"spark.sql.catalog.{catalog_name}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{catalog_name}.type", "hadoop")
        .config(f"spark.sql.catalog.{catalog_name}.warehouse", warehouse)
        # Cache do catalogo Iceberg desabilitado: sem isso, uma leitura logo apos escrita na
        # mesma sessao pode enxergar o Table cacheado antes do commit (visto no teste de
        # integracao, que le a tabela imediatamente depois do foreachBatch escrever nela).
        .config(f"spark.sql.catalog.{catalog_name}.cache-enabled", "false")
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_user)
        .config("spark.hadoop.fs.s3a.secret.key", minio_password)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )


def _ensure_bronze_tables(spark: SparkSession, bronze_table: str, dead_letter_table: str) -> None:
    """`CREATE TABLE IF NOT EXISTS ... USING iceberg` direto aqui: nao ha cliente de infra
    para encapsular atras de um Protocol nesta fatia (sem abstracao especulativa, ADR 0009).
    """
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {bronze_table} (
            kind STRING,
            mmsi BIGINT,
            event_timestamp TIMESTAMP,
            payload STRING,
            kafka_partition INT,
            kafka_offset BIGINT,
            kafka_timestamp TIMESTAMP,
            ingestion_date DATE
        )
        USING iceberg
        PARTITIONED BY (ingestion_date, kind)
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {dead_letter_table} (
            reason STRING,
            raw_value BINARY,
            kafka_key STRING,
            kafka_partition INT,
            kafka_offset BIGINT,
            kafka_timestamp TIMESTAMP,
            ingestion_date DATE
        )
        USING iceberg
        PARTITIONED BY (ingestion_date)
        """
    )


def _ensure_silver_table(spark: SparkSession, silver_table: str) -> None:
    """Uma linha por `PositionReport` processado, campos de identidade nullable embutidos
    (denormalizada — nao um schema de SCD separado, ver docs/plans/slice-2-silver.md)."""
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {silver_table} (
            mmsi BIGINT,
            latitude DOUBLE,
            longitude DOUBLE,
            speed_over_ground DOUBLE,
            course_over_ground DOUBLE,
            nav_status_code INT,
            is_underway BOOLEAN,
            event_timestamp TIMESTAMP,
            imo BIGINT,
            vessel_name STRING,
            ship_type INT,
            has_identity BOOLEAN,
            kafka_timestamp TIMESTAMP,
            ingestion_date DATE
        )
        USING iceberg
        PARTITIONED BY (ingestion_date)
        """
    )


def _ensure_gold_table(spark: SparkSession, gold_table: str) -> None:
    """Uma linha por `(janela, zona)`: densidade (MMSIs distintos) + velocidade media.
    Chave de upsert do `MERGE INTO`: `(window_start, window_end, zone_latitude,
    zone_longitude)` — ver docs/plans/slice-3-gold.md."""
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {gold_table} (
            window_start TIMESTAMP,
            window_end TIMESTAMP,
            zone_latitude DOUBLE,
            zone_longitude DOUBLE,
            vessel_count BIGINT,
            avg_speed_over_ground DOUBLE,
            ingestion_date DATE
        )
        USING iceberg
        PARTITIONED BY (ingestion_date)
        """
    )


def _classify_kafka_row(
    *,
    raw_value: bytes,
    key: bytes | None,
    partition: int,
    offset: int,
    kafka_timestamp: datetime,
) -> (
    tuple[Literal["bronze"], tuple[object, ...]] | tuple[Literal["dead_letter"], tuple[object, ...]]
):
    """Classifica uma linha do micro-batch em bronze valido ou dead-letter.

    Funcao pura (sem SparkSession) para que a decisao de roteamento seja testavel
    isoladamente do cluster; `_process_bronze_batch` so faz I/O em cima do resultado.
    """
    ingestion_date = kafka_timestamp.date()
    try:
        record = parse_kafka_value(raw_value)
    except BronzeParseError as exc:
        return "dead_letter", (
            str(exc),
            raw_value,
            key.decode("utf-8") if key is not None else None,
            partition,
            offset,
            kafka_timestamp,
            ingestion_date,
        )
    return "bronze", (
        record.kind,
        record.mmsi,
        record.event_timestamp,
        record.payload,
        partition,
        offset,
        kafka_timestamp,
        ingestion_date,
    )


def _process_bronze_batch(
    batch_df: DataFrame, _batch_id: int, bronze_table: str, dead_letter_table: str
) -> None:
    """Le o micro-batch uma unica vez e roteia cada linha: bronze valido ou dead-letter."""
    spark = batch_df.sparkSession
    bronze_rows = []
    dead_letter_rows = []

    for row in batch_df.toLocalIterator():
        kind, values = _classify_kafka_row(
            raw_value=row["value"],
            key=row["key"],
            partition=row["partition"],
            offset=row["offset"],
            kafka_timestamp=row["kafka_timestamp"],
        )
        if kind == "bronze":
            bronze_rows.append(values)
        else:
            dead_letter_rows.append(values)

    if bronze_rows:
        spark.createDataFrame(
            bronze_rows,
            schema=(
                "kind STRING, mmsi BIGINT, event_timestamp TIMESTAMP, payload STRING, "
                "kafka_partition INT, kafka_offset BIGINT, kafka_timestamp TIMESTAMP, "
                "ingestion_date DATE"
            ),
        ).writeTo(bronze_table).append()

    if dead_letter_rows:
        spark.createDataFrame(
            dead_letter_rows,
            schema=(
                "reason STRING, raw_value BINARY, kafka_key STRING, kafka_partition INT, "
                "kafka_offset BIGINT, kafka_timestamp TIMESTAMP, ingestion_date DATE"
            ),
        ).writeTo(dead_letter_table).append()


class _IdentityEnrichmentProcessor(StatefulProcessor):
    """`StatefulProcessor` casca: guarda so a `VesselIdentity` corrente por MMSI (com TTL)
    e delega toda a transicao a `domain.enrichment.enrich_position` (ADR 0007/0009). Sem
    stub de tipos para `pyspark.sql.streaming`, os metodos da base ficam sem tipo aqui.
    """

    def __init__(self, identity_state_ttl_ms: int) -> None:
        self._identity_state_ttl_ms = identity_state_ttl_ms

    def init(self, handle: StatefulProcessorHandle) -> None:
        self._identity_state = handle.getValueState(
            "identity", _IDENTITY_STATE_SCHEMA, self._identity_state_ttl_ms
        )

    def handleInputRows(
        self, key: Any, rows: Iterator[pd.DataFrame], timerValues: TimerValues
    ) -> Iterator[pd.DataFrame]:
        (mmsi,) = key
        output_rows: list[dict[str, object]] = []

        for pdf in rows:
            for row in pdf.itertuples(index=False):
                raw = json.loads(row.payload)
                if row.kind == "VesselIdentity":
                    identity = parse_vessel_identity(raw)
                    self._identity_state.update((identity.imo, identity.name, identity.ship_type))
                    continue
                report = parse_position_report(raw)
                state = enrich_position(self._current_identity(mmsi), report)
                output_rows.append(_silver_row(mmsi, state, row.kafka_timestamp))

        if output_rows:
            yield pd.DataFrame(output_rows)

    def close(self) -> None:
        pass

    def _current_identity(self, mmsi: int) -> VesselIdentity | None:
        if not self._identity_state.exists():
            return None
        # `exists()` verdadeiro garante `get()` nao-None; a assinatura da lib e Optional
        # porque cobre o caso sem estado, ja tratado acima.
        imo, name, ship_type = self._identity_state.get()  # type: ignore[misc]
        return VesselIdentity(mmsi=Mmsi(mmsi), imo=imo, name=name, ship_type=ship_type)


def _silver_row(mmsi: int, state: Any, kafka_timestamp: datetime) -> dict[str, object]:
    """Achata o `VesselState` (dominio) numa linha da tabela silver."""
    report = state.last_report
    identity = state.identity
    return {
        "mmsi": mmsi,
        "latitude": report.coordinate.latitude,
        "longitude": report.coordinate.longitude,
        "speed_over_ground": report.speed_over_ground,
        "course_over_ground": report.course_over_ground,
        "nav_status_code": report.nav_status.code,
        "is_underway": report.nav_status.is_underway,
        "event_timestamp": report.timestamp,
        "imo": identity.imo if identity is not None else None,
        "vessel_name": identity.name if identity is not None else None,
        "ship_type": identity.ship_type if identity is not None else None,
        "has_identity": state.has_identity,
        "kafka_timestamp": kafka_timestamp,
        "ingestion_date": kafka_timestamp.date(),
    }


def _build_silver_query(
    spark: SparkSession,
    bronze_table: str,
    silver_table: str,
    checkpoint_location: str,
    identity_state_ttl_ms: int,
    *,
    run_once: bool,
) -> Any:
    """Le o bronze Iceberg como streaming source (nao o Kafka de novo), remove repeticoes
    dentro do watermark e enriquece cada posicao via `_IdentityEnrichmentProcessor`.
    """
    bronze_stream = (
        spark.readStream.format("iceberg")
        # Le desde o inicio do historico da tabela na primeira execucao — equivalente ao
        # `startingOffsets=earliest` do bronze, mas na API de streaming do Iceberg.
        .option("stream-from-timestamp", "0")
        .load(bronze_table)
        .withWatermark("kafka_timestamp", "10 minutes")
        .dropDuplicatesWithinWatermark(["kind", "mmsi", "payload"])
    )

    enriched = bronze_stream.groupBy("mmsi").transformWithStateInPandas(
        statefulProcessor=_IdentityEnrichmentProcessor(identity_state_ttl_ms),
        outputStructType=_SILVER_OUTPUT_SCHEMA,
        outputMode="Update",
        timeMode="ProcessingTime",
    )

    writer = enriched.writeStream.foreachBatch(
        lambda batch_df, _batch_id: batch_df.writeTo(silver_table).append()
    ).option("checkpointLocation", checkpoint_location)

    if run_once:
        writer = writer.trigger(availableNow=True)

    return writer.start()


def _zone_udf(grid_degrees: float) -> Any:
    """UDF fina embrulhando `domain.zone.zone_for` (ADR 0009): a regra de arredondamento
    vive uma vez so no dominio, nao reimplementada em SQL/`floor()`."""

    def _to_zone(latitude: float, longitude: float) -> tuple[float, float]:
        zone = zone_for(Coordinate(latitude=latitude, longitude=longitude), grid_degrees)
        return (zone.latitude, zone.longitude)

    return F.udf(_to_zone, _ZONE_STRUCT_SCHEMA)


def _process_gold_batch(batch_df: DataFrame, _batch_id: int, gold_table: str) -> None:
    """`MERGE INTO` (upsert por janela+zona), nao `append`: `outputMode="update"` reemite
    o mesmo `(window_start, window_end, zone_latitude, zone_longitude)` a cada micro-batch
    conforme a agregacao da janela e atualizada — um `append` duplicaria a linha."""
    spark = batch_df.sparkSession
    batch_df = batch_df.withColumn("ingestion_date", F.to_date("window_start"))
    batch_df.createOrReplaceTempView("_gold_batch")
    spark.sql(
        f"""
        MERGE INTO {gold_table} t
        USING _gold_batch s
        ON t.window_start = s.window_start
           AND t.window_end = s.window_end
           AND t.zone_latitude = s.zone_latitude
           AND t.zone_longitude = s.zone_longitude
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def _build_gold_query(
    spark: SparkSession,
    silver_table: str,
    gold_table: str,
    checkpoint_location: str,
    window_minutes: int,
    watermark_minutes: int,
    grid_degrees: float,
    *,
    run_once: bool,
) -> Any:
    """Le o silver Iceberg como streaming source e agrega densidade de trafego (MMSIs
    distintos) + velocidade media por janela tumbling de event-time e zona geografica.
    """
    zone_udf = _zone_udf(grid_degrees)

    silver_stream = (
        spark.readStream.format("iceberg").option("stream-from-timestamp", "0").load(silver_table)
    )

    zoned = silver_stream.withColumn(
        "_zone", zone_udf(F.col("latitude"), F.col("longitude"))
    ).select("*", "_zone.zone_latitude", "_zone.zone_longitude")

    windowed = (
        zoned.withWatermark("event_timestamp", f"{watermark_minutes} minutes")
        .groupBy(
            F.window("event_timestamp", f"{window_minutes} minutes"),
            "zone_latitude",
            "zone_longitude",
        )
        .agg(
            # countDistinct nao e suportado em streaming DataFrames (AnalysisException);
            # approx_count_distinct (HyperLogLog) e o caminho suportado e, para a
            # cardinalidade tipica por janela/zona, praticamente exato.
            F.approx_count_distinct("mmsi").alias("vessel_count"),
            F.avg("speed_over_ground").alias("avg_speed_over_ground"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "zone_latitude",
            "zone_longitude",
            "vessel_count",
            "avg_speed_over_ground",
        )
    )

    writer = (
        windowed.writeStream.outputMode("update")
        .foreachBatch(
            lambda batch_df, batch_id: _process_gold_batch(batch_df, batch_id, gold_table)
        )
        .option("checkpointLocation", checkpoint_location)
    )

    if run_once:
        writer = writer.trigger(availableNow=True)

    return writer.start()


def _build_bronze_query(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    bronze_table: str,
    dead_letter_table: str,
    checkpoint_location: str,
    *,
    run_once: bool,
) -> Any:
    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr(
            "value",
            "key",
            "partition",
            "offset",
            "timestamp AS kafka_timestamp",
        )
    )

    writer = kafka_stream.writeStream.foreachBatch(
        lambda batch_df, batch_id: _process_bronze_batch(
            batch_df, batch_id, bronze_table, dead_letter_table
        )
    ).option("checkpointLocation", checkpoint_location)

    if run_once:
        writer = writer.trigger(availableNow=True)

    return writer.start()


def main(*, run_once: bool = False) -> None:
    """`run_once=True` usa trigger `availableNow` (finito) em vez do trigger continuo
    padrao — usado pelo teste de integracao para nao bloquear indefinidamente. Nesse modo,
    cada estagio roda ate o fim antes do proximo iniciar (cada um le o anterior como
    streaming source Iceberg, entao precisa do commit anterior ja visivel); no modo
    continuo as tres queries rodam juntas na mesma `SparkSession` (`awaitAnyTermination`).
    """
    bootstrap_servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic = os.environ["KAFKA_TOPIC_AIS"]
    bronze_table = os.environ.get("BRONZE_TABLE", "local.bronze.ais_raw")
    dead_letter_table = os.environ.get("BRONZE_DEAD_LETTER_TABLE", "local.bronze.ais_dead_letter")
    silver_table = os.environ.get("SILVER_TABLE", "local.silver.vessel_position")
    gold_table = os.environ.get("GOLD_TABLE", "local.gold.traffic_metrics")
    bronze_checkpoint = os.environ["SPARK_CHECKPOINT_LOCATION"]
    silver_checkpoint = os.environ["SILVER_CHECKPOINT_LOCATION"]
    gold_checkpoint = os.environ["GOLD_CHECKPOINT_LOCATION"]
    identity_state_ttl_ms = (
        int(os.environ.get("SILVER_IDENTITY_STATE_TTL_MINUTES", "43200")) * 60 * 1000
    )
    gold_window_minutes = int(os.environ.get("GOLD_WINDOW_MINUTES", "5"))
    gold_watermark_minutes = int(os.environ.get("GOLD_WATERMARK_MINUTES", "10"))
    zone_grid_degrees = float(os.environ.get("ZONE_GRID_DEGREES", "0.1"))

    spark = _build_spark_session()
    _ensure_bronze_tables(spark, bronze_table, dead_letter_table)
    _ensure_silver_table(spark, silver_table)
    _ensure_gold_table(spark, gold_table)

    bronze_query = _build_bronze_query(
        spark,
        bootstrap_servers,
        topic,
        bronze_table,
        dead_letter_table,
        bronze_checkpoint,
        run_once=run_once,
    )

    if run_once:
        bronze_query.awaitTermination()
        silver_query = _build_silver_query(
            spark,
            bronze_table,
            silver_table,
            silver_checkpoint,
            identity_state_ttl_ms,
            run_once=True,
        )
        silver_query.awaitTermination()
        gold_query = _build_gold_query(
            spark,
            silver_table,
            gold_table,
            gold_checkpoint,
            gold_window_minutes,
            gold_watermark_minutes,
            zone_grid_degrees,
            run_once=True,
        )
        gold_query.awaitTermination()
    else:
        _build_silver_query(
            spark,
            bronze_table,
            silver_table,
            silver_checkpoint,
            identity_state_ttl_ms,
            run_once=False,
        )
        _build_gold_query(
            spark,
            silver_table,
            gold_table,
            gold_checkpoint,
            gold_window_minutes,
            gold_watermark_minutes,
            zone_grid_degrees,
            run_once=False,
        )
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
