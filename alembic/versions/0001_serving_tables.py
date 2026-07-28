"""Cria vessel_current_state e dark_ship_alerts (spec.md secao 7, ADR 0008)

Revision ID: 0001
Revises:
Create Date: 2026-07-07

"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "vessel_current_state",
        sa.Column("mmsi", sa.BigInteger(), primary_key=True),
        sa.Column("latitude", sa.Double(), nullable=False),
        sa.Column("longitude", sa.Double(), nullable=False),
        sa.Column("speed_over_ground", sa.Double(), nullable=False),
        sa.Column("course_over_ground", sa.Double(), nullable=True),
        sa.Column("nav_status_code", sa.SmallInteger(), nullable=False),
        sa.Column("imo", sa.BigInteger(), nullable=True),
        sa.Column("vessel_name", sa.String(), nullable=True),
        sa.Column("ship_type", sa.SmallInteger(), nullable=True),
        sa.Column("last_seen_at", sa.DateTime(timezone=False), nullable=False),
    )
    op.create_table(
        "dark_ship_alerts",
        sa.Column("mmsi", sa.BigInteger(), primary_key=True),
        sa.Column("last_seen_at", sa.DateTime(timezone=False), primary_key=True),
        sa.Column("last_latitude", sa.Double(), nullable=False),
        sa.Column("last_longitude", sa.Double(), nullable=False),
        sa.Column("detected_at", sa.DateTime(timezone=False), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("dark_ship_alerts")
    op.drop_table("vessel_current_state")
