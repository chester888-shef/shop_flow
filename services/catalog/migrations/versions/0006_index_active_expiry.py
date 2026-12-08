"""Index active reservations in expiry order."""

import sqlalchemy as sa
from alembic import op

revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_index("ix_reservation_active_expiry", "reservation", ["expires_at", "order_id"],
                    postgresql_where=sa.text("status = 'ACTIVE'"))


def downgrade() -> None:
    op.drop_index("ix_reservation_active_expiry", table_name="reservation")
