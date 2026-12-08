from datetime import datetime
from uuid import UUID

from shopflow_common.inbox import InboxFields, OutboxFields
from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    String,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db import Base


class Order(Base):
    __tablename__ = "orders"
    __table_args__ = (
        CheckConstraint("total_minor > 0", name="orders_total_minor_positive"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    user_id: Mapped[int]
    status: Mapped[str]
    total_minor: Mapped[int | None] = mapped_column(BigInteger)
    cancellation_reason: Mapped[str | None] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class OrderItem(Base):
    __tablename__ = "order_items"
    __table_args__ = (
        CheckConstraint("quantity > 0", name="order_items_quantity_positive"),
        CheckConstraint(
            "unit_price_minor > 0", name="order_items_unit_price_minor_positive"
        ),
    )

    order_id: Mapped[int] = mapped_column(ForeignKey("orders.id"), primary_key=True)
    product_id: Mapped[int] = mapped_column(primary_key=True)
    quantity: Mapped[int] = mapped_column(BigInteger)
    unit_price_minor: Mapped[int] = mapped_column(BigInteger)


class OrderSaga(Base):
    __tablename__ = "order_sagas"
    __table_args__ = (
        Index(
            "ix_order_sagas_authorization_deadline",
            "authorization_deadline_at",
            "order_id",
            postgresql_where=text("authorization_deadline_at IS NOT NULL"),
        ),
        Index(
            "ix_order_sagas_capture_deadline",
            "capture_deadline_at",
            "order_id",
            postgresql_where=text("capture_deadline_at IS NOT NULL"),
        ),
    )

    order_id: Mapped[int] = mapped_column(ForeignKey("orders.id"), primary_key=True)
    step: Mapped[str]
    history: Mapped[list[dict]] = mapped_column(JSONB)
    expected_operation_id: Mapped[UUID | None]
    authorization_deadline_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    timed_out_authorization_id: Mapped[UUID | None]
    late_authorization_void_id: Mapped[UUID | None]
    capture_deadline_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    capture_compensation_id: Mapped[UUID | None]


class OrderIdempotency(Base):
    __tablename__ = "order_idempotency"

    user_id: Mapped[int] = mapped_column(primary_key=True)
    key: Mapped[str] = mapped_column(String(255), primary_key=True)
    request_hash: Mapped[str] = mapped_column(String(64))
    response: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True))


class OutboxMessage(OutboxFields, Base):
    __tablename__ = "outbox"
    order_id: Mapped[int] = mapped_column(ForeignKey("orders.id"))


class InboxMessage(InboxFields, Base):
    __tablename__ = "inbox"
    order_id: Mapped[int] = mapped_column(ForeignKey("orders.id"))
