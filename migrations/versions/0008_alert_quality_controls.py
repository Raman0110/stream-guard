"""Store alert notification timestamps for cooldown enforcement."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "0008"
down_revision: str | None = "0007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    columns = {column["name"] for column in inspect(op.get_bind()).get_columns("alert_events")}
    if "last_notified_at" not in columns:
        op.add_column("alert_events", sa.Column("last_notified_at", sa.DateTime(timezone=True)))


def downgrade() -> None:
    op.drop_column("alert_events", "last_notified_at")
