"""Track retries, dead letters and replay requests.

Revision ID: 0007
Revises: 0006
"""

import sqlalchemy as sa
from alembic import op


revision = "0007"
down_revision = "0006"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("inbox", sa.Column("failed_attempts", sa.Integer(), server_default="0", nullable=False))
    op.add_column("inbox", sa.Column("next_attempt_at", sa.DateTime(timezone=True)))
    op.add_column("inbox", sa.Column("dead_lettered_at", sa.DateTime(timezone=True)))
    op.add_column("inbox", sa.Column("last_error", sa.String(500)))
    op.add_column("inbox", sa.Column("replay_request_id", sa.Uuid()))


def downgrade() -> None:
    op.drop_column("inbox", "replay_request_id")
    op.drop_column("inbox", "last_error")
    op.drop_column("inbox", "dead_lettered_at")
    op.drop_column("inbox", "next_attempt_at")
    op.drop_column("inbox", "failed_attempts")
