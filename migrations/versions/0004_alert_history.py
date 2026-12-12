"""Persist alert lifecycle history."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "0004"
down_revision: str | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    inspector = inspect(op.get_bind())
    if "alert_events" not in inspector.get_table_names():
        op.create_table(
            "alert_events",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("fingerprint", sa.String(length=160), nullable=False, unique=True),
            sa.Column("code", sa.String(length=64), nullable=False),
            sa.Column("severity", sa.String(length=16), nullable=False),
            sa.Column("message", sa.Text(), nullable=False),
            sa.Column("sensor_id", sa.String(length=50), nullable=True),
            sa.Column(
                "first_seen",
                sa.DateTime(timezone=True),
                server_default=sa.func.now(),
                nullable=False,
            ),
            sa.Column(
                "last_seen",
                sa.DateTime(timezone=True),
                server_default=sa.func.now(),
                nullable=False,
            ),
            sa.Column("acknowledged_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        )
    indexes = {index["name"] for index in inspect(op.get_bind()).get_indexes("alert_events")}
    if "ix_alert_events_resolved_last_seen" not in indexes:
        op.create_index(
            "ix_alert_events_resolved_last_seen",
            "alert_events",
            ["resolved_at", "last_seen"],
        )


def downgrade() -> None:
    op.drop_index("ix_alert_events_resolved_last_seen", table_name="alert_events")
    op.drop_table("alert_events")
