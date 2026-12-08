"""Persist W3C trace headers with inbox and outbox records.

Revision ID: 0008
Revises: 0007
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0008"
down_revision = "0007"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("inbox", sa.Column("trace_headers", JSONB()))
    op.add_column("outbox", sa.Column("trace_headers", JSONB()))


def downgrade() -> None:
    op.drop_column("outbox", "trace_headers")
    op.drop_column("inbox", "trace_headers")
