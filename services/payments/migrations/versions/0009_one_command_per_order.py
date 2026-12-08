"""Accept one authorize, capture and void command per order."""
import sqlalchemy as sa
from alembic import op

revision = "0009"
down_revision = "0008"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_index(
        "inbox_single_command", "inbox", ["order_id", "message_type"], unique=True,
        postgresql_where=sa.text(
            "message_type IN ('payments.authorize.v1', 'payments.capture.v1', 'payments.void.v1')"
        ),
    )


def downgrade() -> None:
    op.drop_index("inbox_single_command", "inbox")
