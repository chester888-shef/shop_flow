"""Add order pricing and the expected saga operation.

Revision ID: 0004
Revises: 0003
"""

import sqlalchemy as sa
from alembic import op


revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("orders", sa.Column("total_minor", sa.BigInteger(), nullable=True))
    op.create_check_constraint(
        "orders_total_minor_positive", "orders", "total_minor > 0"
    )
    op.add_column(
        "order_sagas", sa.Column("expected_operation_id", sa.Uuid(), nullable=True)
    )
    op.create_table(
        "order_items",
        sa.Column("order_id", sa.Integer(), nullable=False),
        sa.Column("product_id", sa.Integer(), nullable=False),
        sa.Column("quantity", sa.BigInteger(), nullable=False),
        sa.Column("unit_price_minor", sa.BigInteger(), nullable=False),
        sa.CheckConstraint("quantity > 0", name="order_items_quantity_positive"),
        sa.CheckConstraint(
            "unit_price_minor > 0", name="order_items_unit_price_minor_positive"
        ),
        sa.ForeignKeyConstraint(["order_id"], ["orders.id"]),
        sa.PrimaryKeyConstraint("order_id", "product_id"),
    )


def downgrade() -> None:
    op.drop_table("order_items")
    op.drop_column("order_sagas", "expected_operation_id")
    op.drop_constraint("orders_total_minor_positive", "orders", type_="check")
    op.drop_column("orders", "total_minor")
