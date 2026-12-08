from uuid import uuid4

import pytest
from shopflow_common.messaging import MessageEnvelope
from shopflow_common.order_events import (
    ORDER_CANCELLED,
    ORDER_CONFIRMED,
    OrderCancelledPayload,
    OrderConfirmedPayload,
)
from sqlalchemy import func, select

from app.models import InboxMessage, Notification
from app.services import store_order_event
from app.worker import process_pending_notification
from service_db import truncate

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
async def clean(sessions):
    await truncate(sessions, "inbox", "outbox", "notifications")


async def deliver_twice(sessions, message_type, payload):
    envelope = MessageEnvelope(message_id=uuid4(), order_id=payload.order_id, message_type=message_type,
                               sequence=1, payload=payload.model_dump())
    for _ in range(2):
        async with sessions() as session:
            await store_order_event(session, envelope, payload)


async def test_redelivery_sends_one_email(sessions):
    await deliver_twice(sessions, ORDER_CONFIRMED, OrderConfirmedPayload(order_id=1, user_id=1, total_minor=100))
    for expected in (True, False):
        async with sessions() as session:
            assert await process_pending_notification(session) is expected
    async with sessions() as session:
        for model in (InboxMessage, Notification):
            assert await session.scalar(select(func.count()).select_from(model)) == 1


async def test_cancelled_order_gets_its_own_email_once(sessions):
    await deliver_twice(sessions, ORDER_CANCELLED, OrderCancelledPayload(order_id=2, user_id=1, reason="insufficient_stock"))
    async with sessions() as session:
        assert await process_pending_notification(session) is True
        assert await process_pending_notification(session) is False
    async with sessions() as session:
        kinds = (await session.scalars(select(Notification.notification_type))).all()
    assert kinds == ["ORDER_CANCELLED"]
