import asyncio
from os import environ

from aio_pika.abc import AbstractIncomingMessage
from shopflow_common.messaging import MessageEnvelope, consume_messages
from shopflow_common.order_events import ORDER_CONFIRMED, OrderConfirmedPayload

from app.db import session_factory
from app.inbox_retry import policy
from app.services import store_order_confirmed

QUEUE_NAME = "notifications.commands"


async def handle_message(message: AbstractIncomingMessage) -> None:
    envelope = MessageEnvelope.model_validate_json(message.body)
    if envelope.message_type == policy.replay_type:
        async with session_factory().begin() as session:
            await policy.accept_replay(session, envelope)
        await message.ack()
        return

    if envelope.message_type != ORDER_CONFIRMED:
        raise ValueError(f"Unsupported Notifications event: {envelope.message_type}")
    payload = OrderConfirmedPayload.model_validate(envelope.payload)
    if envelope.order_id != payload.order_id:
        raise ValueError("Payload order_id must match the envelope")

    async with session_factory()() as session:
        await store_order_confirmed(session, envelope, payload)
    await message.ack()


async def main() -> None:
    await consume_messages(environ["NOTIFICATIONS_AMQP_URL"], QUEUE_NAME, handle_message)


if __name__ == "__main__":
    asyncio.run(main())
