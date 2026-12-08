"""Track inbox retries, dead letters, and replay requests.

Revision ID: 0003
Revises: 0002
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB


revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("inbox", sa.Column("failed_attempts", sa.Integer(), server_default="0", nullable=False))
    op.add_column("inbox", sa.Column("next_attempt_at", sa.DateTime(timezone=True)))
    op.add_column("inbox", sa.Column("dead_lettered_at", sa.DateTime(timezone=True)))
    op.add_column("inbox", sa.Column("last_error", sa.String(500)))
    op.add_column("inbox", sa.Column("replay_request_id", sa.Uuid()))

    op.create_table(
        "outbox",
        sa.Column("message_id", sa.Uuid(), primary_key=True),
        sa.Column("order_id", sa.Integer(), nullable=False),
        sa.Column("destination", sa.String(), nullable=False),
        sa.Column("message_type", sa.String(), nullable=False),
        sa.Column("sequence", sa.Integer(), nullable=False),
        sa.Column("payload", JSONB(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True)),
    )


def downgrade() -> None:
    op.drop_table("outbox")
    op.drop_column("inbox", "replay_request_id")
    op.drop_column("inbox", "last_error")
    op.drop_column("inbox", "dead_lettered_at")
    op.drop_column("inbox", "next_attempt_at")
    op.drop_column("inbox", "failed_attempts")
