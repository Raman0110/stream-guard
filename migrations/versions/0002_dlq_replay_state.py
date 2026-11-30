"""Track dead-letter replay attempts and successful recovery."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    inspector = inspect(op.get_bind())
    columns = {column["name"] for column in inspector.get_columns("dlq_events")}
    if "replayed_at" not in columns:
        op.add_column("dlq_events", sa.Column("replayed_at", sa.DateTime(timezone=True)))
    if "replay_attempts" not in columns:
        op.add_column(
            "dlq_events",
            sa.Column("replay_attempts", sa.Integer(), server_default=sa.text("0"), nullable=False),
        )
    if "replay_last_error" not in columns:
        op.add_column("dlq_events", sa.Column("replay_last_error", sa.Text()))

    indexes = {index["name"] for index in inspect(op.get_bind()).get_indexes("dlq_events")}
    if "ix_dlq_events_replayed_at" not in indexes:
        op.create_index("ix_dlq_events_replayed_at", "dlq_events", ["replayed_at"])


def downgrade() -> None:
    op.drop_index("ix_dlq_events_replayed_at", table_name="dlq_events")
    op.drop_column("dlq_events", "replay_last_error")
    op.drop_column("dlq_events", "replay_attempts")
    op.drop_column("dlq_events", "replayed_at")
