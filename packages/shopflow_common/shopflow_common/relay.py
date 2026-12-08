import asyncio
import json
import logging
from collections.abc import Callable
from uuid import UUID

from aio_pika import AMQPException, DeliveryMode, Message, connect_robust
from aio_pika.abc import AbstractChannel
from aio_pika.exceptions import ChannelInvalidStateError
from opentelemetry.trace import SpanKind
from sqlalchemy import Table, func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.sql.elements import ColumnElement
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from shopflow_common.messaging import declare_topology, route
from shopflow_common.telemetry import configure_tracing, current_trace_headers, message_span

logger = logging.getLogger(__name__)


async def publish_pending_once(
    session: AsyncSession, channel: AbstractChannel, outbox: Table,
    *, eligible: ColumnElement[bool] | None = None,
    duplicate_id: Callable[[UUID, str], UUID | None] | None = None,
) -> bool:
    async with session.begin():
        statement = (
            select(outbox)
            .where(outbox.c.published_at.is_(None))
            .order_by(outbox.c.created_at, outbox.c.message_id)
            .limit(1)
            .with_for_update()
        )
        if eligible is not None:
            statement = statement.where(eligible)
        row = (await session.execute(statement)).mappings().one_or_none()
        if row is None:
            return False

        original_id = row["message_id"]
        envelope = {
            "order_id": row["order_id"],
            "destination": row["destination"],
            "message_type": row["message_type"],
            "sequence": row["sequence"],
            "payload": row["payload"],
        }
        destination = envelope["destination"]
        exchange_name, routing_key = route(destination)
        exchange = await channel.get_exchange(exchange_name, ensure=False)
        copy_id = duplicate_id(original_id, destination) if duplicate_id else None
        message_ids = (original_id, copy_id) if copy_id else (original_id,)
        for delivery_id in message_ids:
            message_id = str(delivery_id)
            envelope["message_id"] = message_id
            with message_span(
                f"rabbitmq.publish {row['message_type']}", row.get("trace_headers"),
                kind=SpanKind.PRODUCER,
                attributes={
                    "messaging.system": "rabbitmq", "messaging.destination.name": f"{exchange_name}/{routing_key}",
                    "messaging.message.id": message_id, "shopflow.order_id": row["order_id"],
                },
            ):
                await exchange.publish(
                    Message(
                        body=json.dumps(envelope).encode(),
                        content_type="application/json",
                        delivery_mode=DeliveryMode.PERSISTENT,
                        message_id=message_id,
                        headers=current_trace_headers(),
                    ),
                    routing_key=routing_key,
                    mandatory=True,
                    timeout=5,
                )
        await session.execute(
            outbox.update()
            .where(outbox.c.message_id == row["message_id"])
            .values(published_at=func.now())
        )
    return True


async def run_relay(
    amqp_url: str,
    sessions: async_sessionmaker[AsyncSession],
    outbox: Table,
    *,
    service: str,
    duplicate_id: Callable[[UUID, str], UUID | None] | None = None,
    eligible: ColumnElement[bool] | None = None,
) -> None:
    configure_tracing()
    connection = await connect_robust(amqp_url, fail_fast=False)
    async with connection:
        channel = await connection.channel(
            publisher_confirms=True, on_return_raises=True
        )
        # Other services' exchanges and queues come from the broker definitions
        # (infra/rabbitmq): this user may publish to them but not declare them.
        await declare_topology(channel, service)
        while True:
            try:
                await channel.ready()
                async with sessions() as session:
                    if await publish_pending_once(
                        session, channel, outbox, eligible=eligible, duplicate_id=duplicate_id,
                    ):
                        continue
            except (AMQPException, ChannelInvalidStateError, OSError, TimeoutError, SQLAlchemyError):
                logger.exception("Outbox publication failed; will retry")
                await asyncio.sleep(1)
                continue
            await asyncio.sleep(0.25)
