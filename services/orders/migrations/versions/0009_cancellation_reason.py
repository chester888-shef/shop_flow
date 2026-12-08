"""Store why an order was cancelled.

Revision ID: 0009
Revises: 0008
"""

import sqlalchemy as sa
from alembic import op

revision = "0009"
down_revision = "0008"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("orders", sa.Column("cancellation_reason", sa.String(64)))


def downgrade() -> None:
    op.drop_column("orders", "cancellation_reason")
