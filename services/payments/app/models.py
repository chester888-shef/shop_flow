from datetime import datetime
from uuid import UUID

from sqlalchemy import BigInteger, CheckConstraint, DateTime, func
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


class InboxMessage(Base):
    __tablename__ = "inbox"

    message_id: Mapped[UUID] = mapped_column(primary_key=True)
    order_id: Mapped[int]
    message_type: Mapped[str]
    sequence: Mapped[int]
    payload: Mapped[dict] = mapped_column(JSONB)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
