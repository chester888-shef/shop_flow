import asyncio
import json
from contextlib import suppress
from uuid import uuid4

import pytest
from aio_pika import Message, connect
from shopflow_common.inbox import browse_rejected
from shopflow_common.messaging import declare_topology, deliver
from shopflow_common.relay import publish_pending_once, run_relay
from sqlalchemy import func, select
from testcontainers.community.rabbitmq import RabbitMqContainer

from app import consumer
from app.models import InboxMessage, Order, OrderSaga, OutboxMessage
from app.resolve import NotResolvable, close_after_manual_refund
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
        await declare_topology(channel, "catalog")
        queue = await channel.declare_queue("catalog.commands", durable=True)
        await queue.purge()
        async with sessions() as session:
            assert await publish_pending_once(session, channel, OutboxMessage.__table__)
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
        await declare_topology(channel, "orders")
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
        for service in ("notifications", "orders"):
            await channel.exchange_delete(f"{service}.in")
            for kind in ("commands", "dlq", "rejected"):
                await channel.queue_delete(f"{service}.{kind}")
        # As in Compose, the broker definitions hold the topology before any consumer starts.
        await declare_topology(channel, "notifications")
    async with sessions.begin() as session:
        session.add(Order(id=50, user_id=1, status="CONFIRMED"))
        await session.flush()
        session.add(OutboxMessage(message_id=uuid4(), order_id=50, destination="notifications",
                                  message_type="order.confirmed.v1", sequence=1, payload={}))
    relay = asyncio.create_task(run_relay(amqp_url, sessions, OutboxMessage.__table__, service="orders"))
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


async def test_a_dead_lettered_response_does_not_hold_the_authorization_deadline(sessions):
    from datetime import UTC, datetime, timedelta

    from app.worker import process_expired_authorization

    order = await create(sessions)
    authorization_id = uuid4()
    past = datetime.now(UTC) - timedelta(minutes=1)
    async with sessions.begin() as session:
        (await session.get_one(Order, order.order_id)).total_minor = 100
        saga = await session.get_one(OrderSaga, order.order_id)
        saga.step, saga.expected_operation_id, saga.authorization_deadline_at = (
            "AWAITING_AUTHORIZATION", authorization_id, past)
        # A timely answer that keeps failing: while it is still being retried, the Saga waits for it.
        session.add(InboxMessage(
            message_id=uuid4(), order_id=order.order_id, message_type="payment.authorized.v1", sequence=1,
            payload={"order_id": order.order_id, "operation_id": str(authorization_id), "amount_minor": 100},
            received_at=past - timedelta(seconds=1), failed_attempts=3,
        ))
    async with sessions() as session:
        assert await process_expired_authorization(session) is False

    async with sessions.begin() as session:
        message = await session.scalar(select(InboxMessage))
        message.dead_lettered_at = datetime.now(UTC)
    async with sessions() as session:
        assert await process_expired_authorization(session) is True
    async with sessions() as session:
        saga = await session.get_one(OrderSaga, order.order_id)
        assert saga.step == "AWAITING_STOCK_RELEASE" and saga.timed_out_authorization_id == authorization_id


async def waiting_for_manual_review(sessions, step="CAPTURE_REFUND_REJECTED"):
    async with sessions.begin() as session:
        session.add(Order(id=60, user_id=1, status="PENDING", total_minor=1000))
        await session.flush()
        session.add(OrderSaga(order_id=60, step=step, history=[
            {"step": "AWAITING_CAPTURE_COMPENSATION", "event": "payment.capture_rejected.v1", "reason": "capture_declined"},
        ]))


async def resolve(sessions, outstanding):
    async with sessions() as session:
        await close_after_manual_refund(session, 60, outstanding)


async def test_order_is_cancelled_once_the_rest_of_the_money_is_refunded(sessions):
    await waiting_for_manual_review(sessions)
    await resolve(sessions, 0)
    async with sessions() as session:
        order = await session.get_one(Order, 60)
        saga = await session.get_one(OrderSaga, 60)
        types = (await session.scalars(select(OutboxMessage.message_type))).all()
    assert (order.status, order.cancellation_reason, saga.step) == ("CANCELLED", "capture_declined", "CANCELLED")
    assert saga.history[-1]["event"] == "manual.refund_confirmed"
    assert types == ["order.cancelled.v1"]


async def test_order_stays_while_money_is_still_outstanding(sessions):
    await waiting_for_manual_review(sessions)
    with pytest.raises(NotResolvable):
        await resolve(sessions, 300)
    async with sessions() as session:
        assert (await session.get_one(Order, 60)).status == "PENDING"
        assert (await session.get_one(OrderSaga, 60)).step == "CAPTURE_REFUND_REJECTED"


async def test_only_an_order_waiting_for_review_can_be_closed(sessions):
    await waiting_for_manual_review(sessions, step="AWAITING_STOCK_RESTORE")
    with pytest.raises(NotResolvable):
        await resolve(sessions, 0)
