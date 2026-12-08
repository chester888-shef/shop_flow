import asyncio
from os import environ

from aio_pika.abc import AbstractIncomingMessage
from shopflow_common.messaging import MessageEnvelope, consume_messages

from app.db import session_factory
from app.inbox_retry import policy
from app.services import store_inbox_message

QUEUE_NAME = "catalog.commands"


async def handle_message(message: AbstractIncomingMessage) -> None:
    envelope = MessageEnvelope.model_validate_json(message.body)
    if envelope.message_type == policy.replay_type:
        async with session_factory().begin() as session:
            await policy.accept_replay(session, envelope)
        await message.ack()
        return

    async with session_factory()() as session:
        await store_inbox_message(session, envelope.model_dump(mode="json"))
    await message.ack()


async def main() -> None:
    await consume_messages(environ["CATALOG_AMQP_URL"], QUEUE_NAME, handle_message)


if __name__ == "__main__":
    asyncio.run(main())
