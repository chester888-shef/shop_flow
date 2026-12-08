from datetime import datetime
from uuid import UUID

from shopflow_common.inbox import InboxFields, OutboxFields
from sqlalchemy import BigInteger, CheckConstraint, DateTime, Index, String, text
from sqlalchemy import Enum as SAEnum
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db import Base
from app.enums import PaymentOperationKind, PaymentOperationStatus


class PaymentOperation(Base):
    __tablename__ = "paymentoperation"
    __table_args__ = (
        CheckConstraint("amount_minor > 0", name="payment_operation_amount_positive"),
    )

    operation_id: Mapped[UUID] = mapped_column(primary_key=True)
    order_id: Mapped[int]
    amount_minor: Mapped[int] = mapped_column(BigInteger)
    kind: Mapped[PaymentOperationKind] = mapped_column(
        SAEnum(
            PaymentOperationKind,
            name="payment_operation_kind",
            native_enum=False,
            create_constraint=True,
        )
    )
    status: Mapped[PaymentOperationStatus] = mapped_column(
        SAEnum(
            PaymentOperationStatus,
            name="payment_operation_status",
            native_enum=False,
            create_constraint=True,
        )
    )


class InboxMessage(InboxFields, Base):
    __tablename__ = "inbox"
    authorization_error: Mapped[bool] = mapped_column(server_default=text("false"))
    # Refunds can be partial and repeated; the other commands exist once per order.
    __table_args__ = (
        Index(
            "inbox_single_command", "order_id", "message_type", unique=True,
            postgresql_where=text(
                "message_type IN ('payments.authorize.v1', 'payments.capture.v1', 'payments.void.v1')"
            ),
        ),
    )


class OutboxMessage(OutboxFields, Base):
    __tablename__ = "outbox"
    publish_after: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    __table_args__ = (
        Index(
            "outbox_stream_sequence", "destination", "order_id", "sequence", unique=True,
            postgresql_where=text("destination = 'orders'"),
        ),
    )


class PaymentRequest(Base):
    __tablename__ = "payment_requests"

    client_id: Mapped[str] = mapped_column(primary_key=True)
    key: Mapped[str] = mapped_column(String(255), primary_key=True)
    command: Mapped[dict] = mapped_column(JSONB)
    response: Mapped[dict] = mapped_column(JSONB)
