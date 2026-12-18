"""Track candidate model evaluation results over time."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "0009"
down_revision: str | None = "0008"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    tables = set(inspect(op.get_bind()).get_table_names())
    if "model_evaluations" not in tables:
        op.create_table(
            "model_evaluations",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("model_version", sa.String(length=32), nullable=False),
            sa.Column(
                "evaluated_at",
                sa.DateTime(timezone=True),
                server_default=sa.func.now(),
                nullable=False,
            ),
            sa.Column("sample_count", sa.Integer(), nullable=False),
            sa.Column("precision", sa.Float(), nullable=False),
            sa.Column("recall", sa.Float(), nullable=False),
            sa.Column("f1", sa.Float(), nullable=False),
            sa.Column("baseline_version", sa.String(length=32), nullable=True),
            sa.Column("promoted", sa.Boolean(), nullable=False),
        )
    indexes = {index["name"] for index in inspect(op.get_bind()).get_indexes("model_evaluations")}
    if "ix_model_evaluations_version_time" not in indexes:
        op.create_index(
            "ix_model_evaluations_version_time",
            "model_evaluations",
            ["model_version", "evaluated_at"],
            unique=False,
        )


def downgrade() -> None:
    op.drop_table("model_evaluations")
