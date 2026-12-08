"""Persist delayed payment callback publication times."""
import sqlalchemy as sa
from alembic import op

revision = "0007"
down_revision = "0006"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("outbox", sa.Column("publish_after", sa.DateTime(timezone=True)))


def downgrade() -> None:
    op.drop_column("outbox", "publish_after")
