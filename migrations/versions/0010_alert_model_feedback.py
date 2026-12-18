"""Associate anomaly alerts with models and operator feedback."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "0010"
down_revision: str | None = "0009"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    columns = {column["name"] for column in inspect(op.get_bind()).get_columns("alert_events")}
    additions = {
        "model_version": sa.String(length=32),
        "feedback_label": sa.String(length=32),
        "feedback_by": sa.String(length=100),
        "feedback_at": sa.DateTime(timezone=True),
    }
    for name, column_type in additions.items():
        if name not in columns:
            op.add_column("alert_events", sa.Column(name, column_type, nullable=True))


def downgrade() -> None:
    for name in ("feedback_at", "feedback_by", "feedback_label", "model_version"):
        op.drop_column("alert_events", name)
