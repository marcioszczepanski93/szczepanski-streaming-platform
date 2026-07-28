"""Adapters PostgreSQL que implementam `VesselStateSink` e `AlertSink` (ADR 0008).

UPSERT via `INSERT ... ON CONFLICT` (nao Spark JDBC): os ports modelam escrita em lote
por micro-batch e a composition root e o unico modulo que pode falar com pyspark
(ADR 0009), entao os adapters de serving usam `psycopg` puro. Um `INSERT` multi-linha
por chamada (nao um `execute()` por linha): evita N round-trips/commits sincronos ao
Postgres por micro-batch, que dominava a latencia do pipeline.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from streaming_platform.domain.detection import DarkShipAlert
from streaming_platform.domain.vessel import VesselState

if TYPE_CHECKING:
    from collections.abc import Sequence

    import psycopg


def _dedup_keep_last(
    states: Sequence[VesselState],
) -> list[VesselState]:
    """`ON CONFLICT DO UPDATE` nao aceita a mesma chave duas vezes no mesmo `INSERT`
    ("cannot affect row a second time"); um micro-batch pode trazer mais de uma posicao
    do mesmo MMSI, entao mantemos so a mais recente por `event_timestamp` antes de montar
    a query (mesma semantica do upsert linha-a-linha anterior)."""
    latest_by_mmsi: dict[int, VesselState] = {}
    for state in states:
        mmsi = state.last_report.mmsi.value
        current = latest_by_mmsi.get(mmsi)
        if current is None or state.last_report.timestamp >= current.last_report.timestamp:
            latest_by_mmsi[mmsi] = state
    return list(latest_by_mmsi.values())


def _dedup_alerts_keep_last(alerts: Sequence[DarkShipAlert]) -> list[DarkShipAlert]:
    """Mesma razao de `_dedup_keep_last`, chave = (mmsi, last_seen_at)."""
    latest_by_key: dict[tuple[int, object], DarkShipAlert] = {}
    for alert in alerts:
        key = (alert.mmsi.value, alert.last_seen_at)
        current = latest_by_key.get(key)
        if current is None or alert.detected_at >= current.detected_at:
            latest_by_key[key] = alert
    return list(latest_by_key.values())


class PostgresVesselStateSink:
    """Implementa `VesselStateSink`. Upsert em lote, idempotente por chave = MMSI."""

    def __init__(self, connection: psycopg.Connection[object]) -> None:
        self._connection = connection

    def upsert_many(self, states: Sequence[VesselState]) -> None:
        deduped = _dedup_keep_last(states)
        if not deduped:
            return

        values_placeholder = ", ".join(["(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"] * len(deduped))
        params: list[object] = []
        for state in deduped:
            report = state.last_report
            identity = state.identity
            params.extend(
                (
                    report.mmsi.value,
                    report.coordinate.latitude,
                    report.coordinate.longitude,
                    report.speed_over_ground,
                    report.course_over_ground,
                    report.nav_status.code,
                    identity.imo if identity is not None else None,
                    identity.name if identity is not None else None,
                    identity.ship_type if identity is not None else None,
                    report.timestamp,
                )
            )

        with self._connection.cursor() as cursor:
            cursor.execute(
                f"""
                INSERT INTO vessel_current_state (
                    mmsi, latitude, longitude, speed_over_ground, course_over_ground,
                    nav_status_code, imo, vessel_name, ship_type, last_seen_at
                )
                VALUES {values_placeholder}
                ON CONFLICT (mmsi) DO UPDATE SET
                    latitude = EXCLUDED.latitude,
                    longitude = EXCLUDED.longitude,
                    speed_over_ground = EXCLUDED.speed_over_ground,
                    course_over_ground = EXCLUDED.course_over_ground,
                    nav_status_code = EXCLUDED.nav_status_code,
                    imo = EXCLUDED.imo,
                    vessel_name = EXCLUDED.vessel_name,
                    ship_type = EXCLUDED.ship_type,
                    last_seen_at = EXCLUDED.last_seen_at
                """,
                params,
            )
        self._connection.commit()


class PostgresAlertSink:
    """Implementa `AlertSink`. Upsert em lote, idempotente por chave = (MMSI, last_seen_at)."""

    def __init__(self, connection: psycopg.Connection[object]) -> None:
        self._connection = connection

    def upsert_many(self, alerts: Sequence[DarkShipAlert]) -> None:
        deduped = _dedup_alerts_keep_last(alerts)
        if not deduped:
            return

        values_placeholder = ", ".join(["(%s, %s, %s, %s, %s)"] * len(deduped))
        params: list[object] = []
        for alert in deduped:
            params.extend(
                (
                    alert.mmsi.value,
                    alert.last_seen_at,
                    alert.last_coordinate.latitude,
                    alert.last_coordinate.longitude,
                    alert.detected_at,
                )
            )

        with self._connection.cursor() as cursor:
            cursor.execute(
                f"""
                INSERT INTO dark_ship_alerts (
                    mmsi, last_seen_at, last_latitude, last_longitude, detected_at
                )
                VALUES {values_placeholder}
                ON CONFLICT (mmsi, last_seen_at) DO UPDATE SET
                    last_latitude = EXCLUDED.last_latitude,
                    last_longitude = EXCLUDED.last_longitude,
                    detected_at = EXCLUDED.detected_at
                """,
                params,
            )
        self._connection.commit()
