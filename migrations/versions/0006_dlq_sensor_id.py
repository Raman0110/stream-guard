"""Store best-effort sensor IDs for data-quality reporting."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "0006"
down_revision: str | None = "0005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    columns = {column["name"] for column in inspect(op.get_bind()).get_columns("dlq_events")}
    if "sensor_id" not in columns:
        op.add_column("dlq_events", sa.Column("sensor_id", sa.String(length=50), nullable=True))


def downgrade() -> None:
    op.drop_column("dlq_events", "sensor_id")
