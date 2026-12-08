from pydantic import BaseModel
from shopflow_common.messaging import MessageEnvelope
from shopflow_common.order_events import (
    ORDER_CANCELLED,
    ORDER_CONFIRMED,
    OrderCancelledPayload,
    OrderConfirmedPayload,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import InboxMessage, Notification

# Event type -> payload schema and the kind of email it produces.
EVENTS: dict[str, tuple[type[BaseModel], str]] = {
    ORDER_CONFIRMED: (OrderConfirmedPayload, "ORDER_CONFIRMED"),
    ORDER_CANCELLED: (OrderCancelledPayload, "ORDER_CANCELLED"),
}


async def store_order_event(
    session: AsyncSession, envelope: MessageEnvelope, payload: BaseModel
) -> None:
    statement = (
        insert(InboxMessage)
        .values(
            message_id=envelope.message_id,
            order_id=envelope.order_id,
            message_type=envelope.message_type,
            sequence=envelope.sequence,
            payload=payload.model_dump(mode="json"),
        )
        .on_conflict_do_nothing(index_elements=["message_id"])
    )
    async with session.begin():
        await session.execute(statement)


async def record_notification(
    session: AsyncSession, notification_type: str, payload: OrderConfirmedPayload | OrderCancelledPayload
) -> bool:
    """Save the email once per order and kind; False if it was already sent."""
    statement = (
        insert(Notification)
        .values(
            order_id=payload.order_id,
            user_id=payload.user_id,
            notification_type=notification_type,
            status="SENT",
        )
        .on_conflict_do_nothing(index_elements=["order_id", "notification_type"])
        .returning(Notification.id)
    )
    return await session.scalar(statement) is not None
