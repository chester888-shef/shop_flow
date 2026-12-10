import asyncio
from uuid import uuid4

import pytest
from shopflow_common.payment_events import (
    CapturePaymentPayload, CompensateCapturePayload, RefundPaymentPayload,
)
from sqlalchemy import func, select

from app.enums import PaymentOperationKind as Kind
from app.enums import PaymentOperationStatus as Status
from app.models import InboxMessage, OutboxMessage, PaymentOperation
from app.schemas import AuthorizePaymentPayload
from app.schemas import PaymentSubmission
from app.services import (
    PaymentRequestConflict, authorize_payment, capture_payment, compensate_capture, refund_payment, submit_payment,
)
from app.worker import process_pending_authorization, process_pending_capture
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


def submission(order_id=7):
    return PaymentSubmission(order_id=order_id, operation_id=uuid4(), amount_minor=100)


async def submit(sessions, action, body):
    async with sessions() as session:
        return await submit_payment(session, "orders", str(body.operation_id), action, body)


@pytest.mark.parametrize("action", ["authorize", "capture", "void"])
async def test_second_command_of_a_kind_is_rejected_even_when_concurrent(sessions, action):
    results = await asyncio.gather(
        submit(sessions, action, submission()), submit(sessions, action, submission()),
        return_exceptions=True,
    )
    assert sum(isinstance(r, PaymentRequestConflict) for r in results) == 1
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(InboxMessage)) == 1


async def test_provider_500_on_capture_is_retried_until_it_succeeds(sessions, monkeypatch):
    await submit(sessions, "authorize", submission())
    async with sessions() as session:
        await process_pending_authorization(session)
    await submit(sessions, "capture", submission())

    monkeypatch.setenv("PAYMENTS_OPERATION_500_PERCENT", "100")
    async with sessions() as session:
        await process_pending_capture(session)
    assert await total(sessions, Kind.CAPTURE) == 0
    async with sessions.begin() as session:
        command = await session.scalar(select(InboxMessage).where(InboxMessage.message_type == "payments.capture.v1"))
        assert (command.failed_attempts, command.last_error) == (1, "ProviderError")
        command.next_attempt_at = None  # skip the backoff pause

    monkeypatch.setenv("PAYMENTS_OPERATION_500_PERCENT", "0")
    async with sessions() as session:
        assert await process_pending_capture(session)
    assert await total(sessions, Kind.CAPTURE) == 100


async def compensate(sessions, authorization_id, capture_id):
    command = CompensateCapturePayload(
        order_id=1, operation_id=uuid4(), capture_operation_id=capture_id, amount_minor=100
    )
    for _ in range(2):  # a redelivered command must not refund twice
        async with sessions.begin() as session:
            held = await session.get_one(PaymentOperation, authorization_id, with_for_update=True)
            await compensate_capture(session, command, held)
    return command


async def compensation_setup(sessions, already_refunded):
    await capture(sessions)
    async with sessions() as session:
        ids = {
            k: await session.scalar(select(PaymentOperation.operation_id).where(PaymentOperation.kind == k))
            for k in (Kind.AUTHORIZE, Kind.CAPTURE)
        }
    if already_refunded:
        async with sessions.begin() as session:
            await refund_payment(
                session,
                RefundPaymentPayload(order_id=1, operation_id=uuid4(), amount_minor=already_refunded),
                sequence=3,
            )
    return ids


@pytest.mark.parametrize("already_refunded, expected_new", [(0, 100), (40, 60), (100, 0)])
async def test_compensation_refunds_only_what_is_still_owed(sessions, already_refunded, expected_new):
    ids = await compensation_setup(sessions, already_refunded)
    command = await compensate(sessions, ids[Kind.AUTHORIZE], ids[Kind.CAPTURE])

    assert await total(sessions, Kind.REFUND) == 100
    async with sessions() as session:
        events = (await session.scalars(
            select(OutboxMessage).where(OutboxMessage.payload["operation_id"].astext == str(command.operation_id))
        )).all()
    assert len(events) == 1
    assert events[0].message_type == "payment.refunded.v1"
    assert events[0].payload["amount_minor"] == (expected_new or 100)
