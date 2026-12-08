import asyncio
import json
from contextlib import suppress
from uuid import uuid4

import pytest
from aio_pika import Message, connect
from shopflow_common.inbox import browse_rejected
from shopflow_common.messaging import deliver
from shopflow_common.relay import publish_pending_once, run_relay
from sqlalchemy import func, select
from testcontainers.community.rabbitmq import RabbitMqContainer

from app import consumer
from app.relay import QUEUES
from app.models import InboxMessage, Order, OrderSaga, OutboxMessage
from app.schemas import OrderCreate
from app.services import IdempotencyConflict, create_order
from service_db import truncate

pytestmark = pytest.mark.integration
BODY = OrderCreate(items=[{"product_id": 1, "quantity": 1}], latitude=0, longitude=0)


@pytest.fixture(scope="session")
def amqp_url():
    with RabbitMqContainer("rabbitmq:4") as rabbit:
        host, port = rabbit.get_container_host_ip(), rabbit.get_exposed_port(5672)
        yield f"amqp://{rabbit.username}:{rabbit.password}@{host}:{port}/"


@pytest.fixture(autouse=True)
async def clean(sessions, monkeypatch):
    monkeypatch.setattr(consumer, "session_factory", lambda: sessions)
    await truncate(sessions, "inbox", "outbox", "order_idempotency", "order_sagas", "order_items", "orders")


async def create(sessions, key="key", body=BODY):
    async with sessions() as session:
        return await create_order(session, 1, key, body)


async def count(sessions, model):
    async with sessions() as session:
        return await session.scalar(select(func.count()).select_from(model))


async def test_parallel_requests_with_one_key_create_one_saga(sessions):
    first, second = await asyncio.gather(create(sessions), create(sessions))
    assert first == second
    assert [await count(sessions, m) for m in (Order, OrderSaga, OutboxMessage)] == [1, 1, 1]
    with pytest.raises(IdempotencyConflict):
        await create(sessions, body=BODY.model_copy(update={"latitude": 1.0}))


async def test_outbox_to_broker_and_duplicate_delivery_to_inbox(sessions, amqp_url):
    order = await create(sessions)
    connection = await connect(amqp_url)
    async with connection:
        channel = await connection.channel(on_return_raises=True)
        queue = await channel.declare_queue("catalog.commands", durable=True)
        await queue.purge()
        async with sessions() as session:
            assert await publish_pending_once(session, channel.default_exchange, OutboxMessage.__table__)
        published = await queue.get(timeout=5)
        assert json.loads(published.body)["order_id"] == order.order_id
        await published.ack()

        results = await channel.declare_queue("orders.commands", durable=True)
        envelope = {"message_id": str(uuid4()), "order_id": order.order_id,
                    "message_type": "stock.rejected.v1", "sequence": 1, "payload": {"order_id": order.order_id}}
        for _ in range(2):
            await channel.default_exchange.publish(Message(json.dumps(envelope).encode()), results.name)
            await consumer.handle_message(await results.get(timeout=5))
    assert await count(sessions, InboxMessage) == 1


async def test_unreadable_message_is_parked_after_five_attempts_and_can_be_requeued(sessions, amqp_url):
    connection = await connect(amqp_url)
    async with connection:
        channel = await connection.channel()
        queue = await channel.declare_queue("orders.commands", durable=True)
        await queue.purge()
        await channel.default_exchange.publish(Message(b"not json", message_id="broken"), queue.name)
        attempts = []

        async def handle(message):
            attempts.append(1)
            await consumer.handle_message(message)

        await deliver(channel, "orders", await queue.get(timeout=5), handle, base_delay=0.01)
        assert len(attempts) == 5
        assert [e["message_id"] for e in await browse_rejected(amqp_url, "orders")] == ["broken"]
        assert await browse_rejected(amqp_url, "orders", requeue_id="broken")
        again = await queue.get(timeout=5)
        assert again.body == b"not json"
        await again.ack()
    assert await browse_rejected(amqp_url, "orders") == []


async def test_relay_does_not_stall_when_a_consumer_never_started(sessions, amqp_url):
    connection = await connect(amqp_url)
    async with connection:
        channel = await connection.channel()
        for name in QUEUES:
            await channel.queue_delete(name)
    async with sessions.begin() as session:
        session.add(Order(id=50, user_id=1, status="CONFIRMED"))
        await session.flush()
        session.add(OutboxMessage(message_id=uuid4(), order_id=50, destination="notifications",
                                  message_type="order.confirmed.v1", sequence=1, payload={}))
    relay = asyncio.create_task(run_relay(amqp_url, sessions, OutboxMessage.__table__, declare_queues=QUEUES))
    try:
        async with asyncio.timeout(10):
            while True:
                async with sessions() as session:
                    if await session.scalar(select(OutboxMessage.published_at)):
                        break
                await asyncio.sleep(0.1)
    finally:
        relay.cancel()
        # Wait for the relay to close its broker connection before the container goes away.
        with suppress(asyncio.CancelledError):
            await relay
