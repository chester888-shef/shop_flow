import asyncio
from os import environ

from aio_pika.abc import AbstractIncomingMessage
from shopflow_common.messaging import consume_messages
from sqlalchemy.dialects.postgresql import insert

from app.db import session_factory
from app.inbox_retry import policy
from app.models import InboxMessage
from app.schemas import OrderResultEnvelope

QUEUE_NAME = "orders.commands"


async def handle_message(message: AbstractIncomingMessage) -> None:
    envelope = OrderResultEnvelope.model_validate_json(message.body)
    if envelope.message_type == policy.replay_type:
        async with session_factory().begin() as session:
            await policy.accept_replay(session, envelope)
        await message.ack()
        return

    statement = (
        insert(InboxMessage)
        .values(
            message_id=envelope.message_id,
            order_id=envelope.order_id,
            message_type=envelope.message_type,
            sequence=envelope.sequence,
            payload=envelope.payload,
        )
        .on_conflict_do_nothing(index_elements=["message_id"])
    )
    async with session_factory().begin() as session:
        await session.execute(statement)
    await message.ack()


async def main() -> None:
    await consume_messages(environ["ORDERS_AMQP_URL"], QUEUE_NAME, handle_message)


if __name__ == "__main__":
    asyncio.run(main())
