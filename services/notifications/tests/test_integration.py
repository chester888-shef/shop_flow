from uuid import uuid4

import pytest
from shopflow_common.messaging import MessageEnvelope
from shopflow_common.order_events import ORDER_CONFIRMED, OrderConfirmedPayload
from sqlalchemy import func, select

from app.models import InboxMessage, Notification
from app.services import store_order_confirmed
from app.worker import process_pending_notification

pytestmark = pytest.mark.integration


async def test_redelivery_sends_one_email(sessions):
    payload = OrderConfirmedPayload(order_id=1, user_id=1, total_minor=100)
    envelope = MessageEnvelope(message_id=uuid4(), order_id=1, message_type=ORDER_CONFIRMED,
                               sequence=1, payload=payload.model_dump())
    for _ in range(2):
        async with sessions() as session:
            await store_order_confirmed(session, envelope, payload)
    for expected in (True, False):
        async with sessions() as session:
            assert await process_pending_notification(session) is expected
    async with sessions() as session:
        for model in (InboxMessage, Notification):
            assert await session.scalar(select(func.count()).select_from(model)) == 1
