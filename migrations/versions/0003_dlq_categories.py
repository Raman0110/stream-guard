"""Categorize rejected messages for data-quality reporting."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "0003"
down_revision: str | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    inspector = inspect(op.get_bind())
    columns = {column["name"] for column in inspector.get_columns("dlq_events")}
    if "category" not in columns:
        op.add_column(
            "dlq_events",
            sa.Column(
                "category",
                sa.String(length=64),
                server_default="schema_violation",
                nullable=False,
            ),
        )


def downgrade() -> None:
    op.drop_column("dlq_events", "category")
