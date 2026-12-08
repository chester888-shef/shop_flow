from shopflow_common.messaging import MessageEnvelope
from shopflow_common.order_events import OrderConfirmedPayload
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import InboxMessage, Notification


async def store_order_confirmed(
    session: AsyncSession, envelope: MessageEnvelope, payload: OrderConfirmedPayload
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


async def record_order_confirmation(
    session: AsyncSession, payload: OrderConfirmedPayload
) -> bool:
    statement = (
        insert(Notification)
        .values(
            order_id=payload.order_id,
            user_id=payload.user_id,
            notification_type="ORDER_CONFIRMED",
            status="SENT",
        )
        .on_conflict_do_nothing(index_elements=["order_id", "notification_type"])
        .returning(Notification.id)
    )
    return await session.scalar(statement) is not None
