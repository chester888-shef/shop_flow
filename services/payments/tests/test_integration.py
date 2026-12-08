import asyncio
from uuid import uuid4

import pytest
from shopflow_common.payment_events import CapturePaymentPayload, RefundPaymentPayload
from sqlalchemy import func, select

from app.enums import PaymentOperationKind as Kind
from app.enums import PaymentOperationStatus as Status
from app.models import OutboxMessage, PaymentOperation
from app.schemas import AuthorizePaymentPayload
from app.services import authorize_payment, capture_payment, refund_payment
from service_db import truncate

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
async def clean(sessions):
    await truncate(sessions, "paymentoperation", "outbox", "inbox", "payment_requests")


async def capture(sessions, order_id=1, amount=100):
    """Authorize once, then deliver the same capture command twice."""
    authorization = AuthorizePaymentPayload(order_id=order_id, operation_id=uuid4(), amount_minor=amount)
    async with sessions.begin() as session:
        await authorize_payment(session, authorization)
    command = CapturePaymentPayload(order_id=order_id, operation_id=uuid4(), amount_minor=amount)
    for _ in range(2):
        async with sessions.begin() as session:
            held = await session.get_one(PaymentOperation, authorization.operation_id, with_for_update=True)
            await capture_payment(session, command, held)


async def total(sessions, kind):
    async with sessions() as session:
        return await session.scalar(
            select(func.coalesce(func.sum(PaymentOperation.amount_minor), 0))
            .where(PaymentOperation.kind == kind, PaymentOperation.status == Status.SUCCEEDED)
        )


async def test_repeated_capture_charges_once(sessions):
    await capture(sessions)
    assert await total(sessions, Kind.CAPTURE) == 100
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(OutboxMessage)) == 2


async def test_concurrent_refunds_never_exceed_the_capture(sessions):
    await capture(sessions)

    async def refund(sequence):
        payload = RefundPaymentPayload(order_id=1, operation_id=uuid4(), amount_minor=60)
        async with sessions.begin() as session:
            await refund_payment(session, payload, sequence=sequence)

    await asyncio.gather(refund(3), refund(4))
    assert await total(sessions, Kind.REFUND) == 60
