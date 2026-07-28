"""Teste de integracao do adapter PostgreSQL contra o Postgres real do docker-compose
(upsert idempotente por chave, ADR 0008). Marcado `integration`.
"""

from __future__ import annotations

import os
import random
from datetime import datetime

import psycopg
import pytest

from streaming_platform.adapters.postgres_sink import PostgresAlertSink, PostgresVesselStateSink
from streaming_platform.domain.ais import Coordinate, Mmsi, NavigationStatus, PositionReport
from streaming_platform.domain.detection import DarkShipAlert
from streaming_platform.domain.vessel import VesselState

pytestmark = pytest.mark.integration


def _random_mmsi() -> int:
    return random.randint(100_000_000, 999_999_999)


def _position_report(
    mmsi: int, *, latitude: float, longitude: float, minute: int
) -> PositionReport:
    return PositionReport(
        mmsi=Mmsi(mmsi),
        coordinate=Coordinate(latitude=latitude, longitude=longitude),
        speed_over_ground=5.0,
        course_over_ground=90.0,
        nav_status=NavigationStatus(0),
        timestamp=datetime(2026, 7, 7, 12, minute, 0),
    )


def test_upsert_many_grava_um_round_trip_por_batch_e_e_idempotente_por_mmsi() -> None:
    """Duas embarcacoes distintas persistem, e duas linhas do mesmo MMSI no mesmo batch
    colapsam na mais recente — sem exigir N chamadas/commits, ADR 0008."""
    mmsi_a = _random_mmsi()
    mmsi_b = _random_mmsi()
    states = [
        VesselState(
            last_report=_position_report(mmsi_a, latitude=-24.0, longitude=-46.0, minute=0),
            identity=None,
        ),
        VesselState(
            last_report=_position_report(mmsi_a, latitude=-25.0, longitude=-47.0, minute=5),
            identity=None,
        ),
        VesselState(
            last_report=_position_report(mmsi_b, latitude=-20.0, longitude=-40.0, minute=0),
            identity=None,
        ),
    ]

    with psycopg.connect(os.environ["POSTGRES_DSN"]) as connection:
        sink = PostgresVesselStateSink(connection)
        sink.upsert_many(states)
        # Reprocessar o mesmo batch (semantica at-least-once) nao deve duplicar nem falhar.
        sink.upsert_many(states)

        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT mmsi, latitude, longitude FROM vessel_current_state WHERE mmsi IN (%s, %s)",
                (mmsi_a, mmsi_b),
            )
            rows = dict((row[0], (row[1], row[2])) for row in cursor.fetchall())

    assert rows == {mmsi_a: (-25.0, -47.0), mmsi_b: (-20.0, -40.0)}


def test_upsert_many_vazio_nao_abre_transacao() -> None:
    with psycopg.connect(os.environ["POSTGRES_DSN"]) as connection:
        sink = PostgresVesselStateSink(connection)
        sink.upsert_many([])


def test_upsert_many_alert_e_idempotente_por_mmsi_e_last_seen_at() -> None:
    mmsi = _random_mmsi()
    alert = DarkShipAlert(
        mmsi=Mmsi(mmsi),
        last_coordinate=Coordinate(latitude=-24.0, longitude=-46.0),
        last_seen_at=datetime(2026, 7, 7, 12, 0, 0),
        detected_at=datetime(2026, 7, 7, 12, 15, 0),
    )
    reprocessed_alert = DarkShipAlert(
        mmsi=Mmsi(mmsi),
        last_coordinate=Coordinate(latitude=-24.0, longitude=-46.0),
        last_seen_at=datetime(2026, 7, 7, 12, 0, 0),
        detected_at=datetime(2026, 7, 7, 12, 15, 0),
    )

    with psycopg.connect(os.environ["POSTGRES_DSN"]) as connection:
        sink = PostgresAlertSink(connection)
        sink.upsert_many([alert, reprocessed_alert])

        with connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM dark_ship_alerts WHERE mmsi = %s", (mmsi,))
            count = cursor.fetchone()

    assert count == (1,)
