"""Add indexes used by dashboard history and investigation queries."""

from collections.abc import Sequence

from alembic import op
from sqlalchemy import inspect

revision: str = "0007"
down_revision: str | None = "0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _create_index_if_missing(name: str, table: str, columns: list[str]) -> None:
    existing = {index["name"] for index in inspect(op.get_bind()).get_indexes(table)}
    if name not in existing:
        op.create_index(name, table, columns, unique=False)


def upgrade() -> None:
    _create_index_if_missing("ix_readings_ts", "readings", ["ts"])
    _create_index_if_missing(
        "ix_predictions_anomaly_reading", "predictions", ["is_anomaly", "reading_id"]
    )
    _create_index_if_missing(
        "ix_dlq_events_received_category_sensor",
        "dlq_events",
        ["received_at", "category", "sensor_id"],
    )
    _create_index_if_missing(
        "ix_alert_events_history_filters",
        "alert_events",
        ["last_seen", "severity", "sensor_id"],
    )


def downgrade() -> None:
    for name, table in (
        ("ix_alert_events_history_filters", "alert_events"),
        ("ix_dlq_events_received_category_sensor", "dlq_events"),
        ("ix_predictions_anomaly_reading", "predictions"),
        ("ix_readings_ts", "readings"),
    ):
        op.drop_index(name, table_name=table)
