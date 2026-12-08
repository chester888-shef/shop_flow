from collections.abc import Awaitable, Callable
from uuid import UUID

from aio_pika import connect_robust
from aio_pika.abc import AbstractIncomingMessage
from pydantic import BaseModel, Field


class MessageEnvelope(BaseModel):
    message_id: UUID
    order_id: int = Field(gt=0)
    message_type: str = Field(min_length=1)
    sequence: int = Field(gt=0)
    payload: dict


async def consume_messages(
    amqp_url: str,
    queue_name: str,
    handle_message: Callable[[AbstractIncomingMessage], Awaitable[None]],
) -> None:
    connection = await connect_robust(amqp_url)
    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=1)
        queue = await channel.declare_queue(queue_name, durable=True)

        async with queue.iterator() as deliveries:
            async for message in deliveries:
                await handle_message(message)
