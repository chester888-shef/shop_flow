from datetime import datetime

from shopflow_common.inbox import InboxFields, OutboxFields
from sqlalchemy import DateTime, UniqueConstraint, func
from sqlalchemy.orm import Mapped, mapped_column

from app.db import Base


class InboxMessage(InboxFields, Base):
    __tablename__ = "inbox"


class OutboxMessage(OutboxFields, Base):
    __tablename__ = "outbox"


class Notification(Base):
    __tablename__ = "notifications"
    __table_args__ = (
        UniqueConstraint(
            "order_id", "notification_type", name="notifications_order_type_unique"
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    order_id: Mapped[int]
    user_id: Mapped[int]
    notification_type: Mapped[str]
    status: Mapped[str]
    sent_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
