import asyncio
import logging
from collections.abc import Awaitable, Callable
from uuid import UUID

from aio_pika import DeliveryMode, ExchangeType, Message, connect_robust
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage
from opentelemetry.trace import SpanKind
from pydantic import BaseModel, Field
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError

from shopflow_common.telemetry import configure_tracing, message_span

MAX_DELIVERY_ATTEMPTS = 5
logger = logging.getLogger(__name__)


class MessageEnvelope(BaseModel):
    message_id: UUID
    order_id: int = Field(gt=0)
    message_type: str = Field(min_length=1)
    sequence: int = Field(gt=0)
    payload: dict


COMMANDS, DLQ, REJECTED = "commands", "dlq", "rejected"


def rejected_queue(service: str) -> str:
    return f"{service}.{REJECTED}"


def inbox_exchange(service: str) -> str:
    """The only way into a service's queues.

    Publishing to the default exchange would reach any queue, so every service publishes
    to named exchanges instead, and RabbitMQ write permissions say which ones it may use
    (for example, Notifications cannot send commands to Payments).
    """
    return f"{service}.in"


def route(destination: str) -> tuple[str, str]:
    """Outbox destination ("payments" or "orders.dlq") -> exchange and routing key."""
    service, _, kind = destination.partition(".")
    return inbox_exchange(service), kind or COMMANDS


async def declare_topology(channel: AbstractChannel, service: str) -> None:
    """Declare the service's own exchange and queues; the broker definitions hold the same."""
    exchange = await channel.declare_exchange(inbox_exchange(service), ExchangeType.DIRECT, durable=True)
    for kind in (COMMANDS, DLQ, REJECTED):
        queue = await channel.declare_queue(f"{service}.{kind}", durable=True)
        await queue.bind(exchange, routing_key=kind)


def _is_outage(error: Exception) -> bool:
    """A broken dependency says nothing about the message itself."""
    if isinstance(error, (OSError, TimeoutError, OperationalError, InterfaceError)):
        return True
    return isinstance(error, DBAPIError) and error.connection_invalidated


async def deliver(
    channel: AbstractChannel,
    service: str,
    message: AbstractIncomingMessage,
    handle_message: Callable[[AbstractIncomingMessage], Awaitable[None]],
    *,
    base_delay: float = 1.0,
) -> None:
    """Run the handler; park a message that cannot be accepted after five attempts.

    Such a message never reaches Inbox, so Inbox retries cannot cover it. The original
    delivery is moved unchanged, and acknowledged only after the broker confirms the copy.
    """
    for attempt in range(1, MAX_DELIVERY_ATTEMPTS + 1):
        try:
            await handle_message(message)
            return
        except Exception as error:
            if _is_outage(error):
                raise
            logger.warning(
                "Message handling failed message_id=%s attempt=%s error=%s",
                message.message_id, attempt, type(error).__name__,
            )
            if attempt == MAX_DELIVERY_ATTEMPTS:
                exchange = await channel.get_exchange(inbox_exchange(service), ensure=False)
                await exchange.publish(
                    Message(
                        body=message.body,
                        content_type=message.content_type,
                        delivery_mode=DeliveryMode.PERSISTENT,
                        message_id=message.message_id,
                        headers={**(message.headers or {}), "x-error": type(error).__name__},
                    ),
                    routing_key=REJECTED,
                    mandatory=True,
                    timeout=5,
                )
                await message.ack()
                return
            await asyncio.sleep(base_delay * 2 ** (attempt - 1))


async def consume_messages(
    amqp_url: str,
    queue_name: str,
    handle_message: Callable[[AbstractIncomingMessage], Awaitable[None]],
) -> None:
    configure_tracing()
    connection = await connect_robust(amqp_url)
    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=1)
        service = queue_name.split(".", 1)[0]
        await declare_topology(channel, service)
        queue = await channel.declare_queue(queue_name, durable=True)

        async with queue.iterator() as deliveries:
            async for message in deliveries:
                with message_span(
                    f"rabbitmq.receive {queue_name}", message.headers, kind=SpanKind.CONSUMER,
                    attributes={
                        "messaging.system": "rabbitmq", "messaging.destination.name": queue_name,
                        "messaging.message.id": message.message_id or "",
                    },
                ):
                    await deliver(channel, service, message, handle_message)
