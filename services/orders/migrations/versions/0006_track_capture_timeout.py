"""Track capture deadlines and payment compensation.

Revision ID: 0006
Revises: 0005
"""

import sqlalchemy as sa
from alembic import op


revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("order_sagas", sa.Column("capture_deadline_at", sa.DateTime(timezone=True)))
    op.add_column("order_sagas", sa.Column("capture_compensation_id", sa.Uuid()))
    op.execute(
        """
        UPDATE order_sagas AS saga
        SET capture_deadline_at = command.created_at + interval '30 seconds'
        FROM outbox AS command
        WHERE saga.step = 'AWAITING_CAPTURE'
          AND saga.order_id = command.order_id
          AND saga.expected_operation_id = command.message_id
          AND command.destination = 'payments'
          AND command.message_type = 'payments.capture.v1'
        """
    )
    op.create_index(
        "ix_order_sagas_capture_deadline", "order_sagas", ["capture_deadline_at", "order_id"],
        postgresql_where=sa.text("capture_deadline_at IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_order_sagas_capture_deadline", table_name="order_sagas")
    op.drop_column("order_sagas", "capture_compensation_id")
    op.drop_column("order_sagas", "capture_deadline_at")
