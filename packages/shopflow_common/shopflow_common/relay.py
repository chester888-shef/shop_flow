import asyncio
import json
import logging

from aio_pika import AMQPException, DeliveryMode, Message, connect_robust
from aio_pika.abc import AbstractExchange
from sqlalchemy import Table, func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

logger = logging.getLogger(__name__)


async def publish_pending_once(
    session: AsyncSession, exchange: AbstractExchange, outbox: Table
) -> bool:
    async with session.begin():
        statement = (
            select(outbox)
            .where(outbox.c.published_at.is_(None))
            .order_by(outbox.c.created_at, outbox.c.message_id)
            .limit(1)
            .with_for_update()
        )
        row = (await session.execute(statement)).mappings().one_or_none()
        if row is None:
            return False

        message_id = str(row["message_id"])
        envelope = {
            "message_id": message_id,
            "order_id": row["order_id"],
            "destination": row["destination"],
            "message_type": row["message_type"],
            "sequence": row["sequence"],
            "payload": row["payload"],
        }
        await exchange.publish(
            Message(
                body=json.dumps(envelope).encode(),
                content_type="application/json",
                delivery_mode=DeliveryMode.PERSISTENT,
                message_id=message_id,
            ),
            routing_key=f"{envelope['destination']}.commands",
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
    amqp_url: str, sessions: async_sessionmaker[AsyncSession], outbox: Table
) -> None:
    connection = await connect_robust(amqp_url, fail_fast=False)
    async with connection:
        channel = await connection.channel(
            publisher_confirms=True, on_return_raises=True
        )
        while True:
            try:
                async with sessions() as session:
                    if await publish_pending_once(session, channel.default_exchange, outbox):
                        continue
            except (AMQPException, OSError, TimeoutError, SQLAlchemyError):
                logger.exception("Outbox publication failed; will retry")
                await asyncio.sleep(1)
                continue
            await asyncio.sleep(0.25)
