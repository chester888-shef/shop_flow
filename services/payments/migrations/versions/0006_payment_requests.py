"""Persist idempotent HTTP command receipts."""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "payment_requests",
        sa.Column("client_id", sa.String(), primary_key=True),
        sa.Column("key", sa.String(255), primary_key=True),
        sa.Column("command", JSONB(), nullable=False),
        sa.Column("response", JSONB(), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("payment_requests")
