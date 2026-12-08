"""Payments use cases for authorization, capture, void, and refund."""

from shopflow_common.messaging import MessageEnvelope
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import InboxMessage
from app.schemas import AuthorizePaymentPayload


async def store_authorize_command(
    session: AsyncSession, envelope: MessageEnvelope, payload: AuthorizePaymentPayload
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
