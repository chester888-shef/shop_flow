"""Track the authorization deadline and its compensation in the Saga.

Revision ID: 0005
Revises: 0004
"""

import sqlalchemy as sa
from alembic import op


revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "order_sagas", sa.Column("authorization_deadline_at", sa.DateTime(timezone=True))
    )
    op.add_column("order_sagas", sa.Column("timed_out_authorization_id", sa.Uuid()))
    op.add_column("order_sagas", sa.Column("late_authorization_void_id", sa.Uuid()))
    op.execute(
        """
        UPDATE order_sagas AS saga
        SET authorization_deadline_at = command.created_at + interval '30 seconds'
        FROM outbox AS command
        WHERE saga.step = 'AWAITING_AUTHORIZATION'
          AND saga.order_id = command.order_id
          AND saga.expected_operation_id = command.message_id
          AND command.destination = 'payments'
          AND command.message_type = 'payments.authorize.v1'
        """
    )
    op.create_index(
        "ix_order_sagas_authorization_deadline",
        "order_sagas",
        ["authorization_deadline_at", "order_id"],
        postgresql_where=sa.text("authorization_deadline_at IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_order_sagas_authorization_deadline", table_name="order_sagas")
    op.drop_column("order_sagas", "late_authorization_void_id")
    op.drop_column("order_sagas", "timed_out_authorization_id")
    op.drop_column("order_sagas", "authorization_deadline_at")
