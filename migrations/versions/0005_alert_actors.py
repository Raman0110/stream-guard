"""Record operators who acknowledge or resolve alerts."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "0005"
down_revision: str | None = "0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    columns = {column["name"] for column in inspect(op.get_bind()).get_columns("alert_events")}
    if "acknowledged_by" not in columns:
        op.add_column("alert_events", sa.Column("acknowledged_by", sa.String(length=100)))
    if "resolved_by" not in columns:
        op.add_column("alert_events", sa.Column("resolved_by", sa.String(length=100)))


def downgrade() -> None:
    op.drop_column("alert_events", "resolved_by")
    op.drop_column("alert_events", "acknowledged_by")
