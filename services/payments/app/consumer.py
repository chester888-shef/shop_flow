import asyncio
from os import environ

from aio_pika.abc import AbstractIncomingMessage
from shopflow_common.messaging import MessageEnvelope, consume_messages

from app.db import session_factory
from app.schemas import AuthorizePaymentPayload
from app.services import store_authorize_command

QUEUE_NAME = "payments.commands"


async def handle_message(message: AbstractIncomingMessage) -> None:
    envelope = MessageEnvelope.model_validate_json(message.body)
    if envelope.message_type != "payments.authorize.v1":
        raise ValueError(f"Unsupported Payments command: {envelope.message_type}")
    payload = AuthorizePaymentPayload.model_validate(envelope.payload)
    if envelope.order_id != payload.order_id:
        raise ValueError("Payload order_id must match the envelope")

    async with session_factory()() as session:
        await store_authorize_command(session, envelope, payload)
    await message.ack()


async def main() -> None:
    await consume_messages(environ["PAYMENTS_AMQP_URL"], QUEUE_NAME, handle_message)


if __name__ == "__main__":
    asyncio.run(main())
