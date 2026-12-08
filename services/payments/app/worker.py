import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import timedelta
from functools import partial
from random import random
from os import environ
from typing import TypeVar

from shopflow_common.payment_events import (
    PAYMENT_AUTHORIZE,
    PAYMENT_CAPTURE,
    PAYMENT_COMPENSATE_CAPTURE,
    PAYMENT_REFUND,
    PAYMENT_VOID,
    CapturePaymentPayload,
    CompensateCapturePayload,
    RefundPaymentPayload,
    VoidPaymentPayload,
)
from shopflow_common.telemetry import configure_tracing
from sqlalchemy import case, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.db import session_factory
from app.latency import callback_latency
from app.inbox_retry import policy
from app.enums import PaymentOperationKind, PaymentOperationStatus
from app.models import InboxMessage, PaymentOperation
from app.schemas import AuthorizePaymentPayload
from app.services import (
    authorize_payment, capture_payment, compensate_capture, refund_payment, void_payment,
)

logger = logging.getLogger(__name__)


class ProviderError(Exception):
    """The mock provider answered 500 before doing anything."""


def _call_provider() -> None:
    """Fail this attempt with the configured probability; Inbox retries it with backoff."""
    percent = int(environ.get("PAYMENTS_OPERATION_500_PERCENT", "0"))
    if not 0 <= percent <= 100:
        raise ValueError("PAYMENTS_OPERATION_500_PERCENT must be between 0 and 100")
    if random() * 100 < percent:
        raise ProviderError
PaymentCommand = TypeVar(
    "PaymentCommand", CapturePaymentPayload, CompensateCapturePayload, VoidPaymentPayload
)


async def process_pending_authorization(
    session: AsyncSession, *, decline: bool = False, callback_delay: timedelta | None = None,
) -> bool:
    async with session.begin():
        statement = (
            select(InboxMessage)
            .where(
                *policy.ready(),
                InboxMessage.message_type == PAYMENT_AUTHORIZE,
                InboxMessage.sequence == 1,
            )
            .order_by(InboxMessage.received_at, InboxMessage.message_id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        message = (await session.scalars(statement)).one_or_none()
        if message is None:
            return False

        async with policy.attempt(session, message):
            payload = AuthorizePaymentPayload.model_validate(message.payload)
            if payload.order_id != message.order_id:
                raise ValueError("Payload order_id must match the Inbox message")

            await authorize_payment(
                session, payload, decline=decline, provider_error=message.authorization_error,
                callback_delay=callback_delay,
            )
    return True


async def process_pending_capture(
    session: AsyncSession, *, decline: bool = False, callback_delay: timedelta | None = None,
) -> bool:
    return await _process_authorized_operation(
        session, PAYMENT_CAPTURE, CapturePaymentPayload,
        partial(capture_payment, decline=decline, callback_delay=callback_delay),
    )


async def process_pending_void(session: AsyncSession) -> bool:
    return await _process_authorized_operation(
        session, PAYMENT_VOID, VoidPaymentPayload, void_payment
    )


async def process_pending_capture_compensation(session: AsyncSession) -> bool:
    return await _process_authorized_operation(
        session, PAYMENT_COMPENSATE_CAPTURE, CompensateCapturePayload, compensate_capture,
        sequence=3,
    )


async def process_pending_refund(session: AsyncSession) -> bool:
    async with session.begin():
        previous = aliased(InboxMessage)
        predecessor_type = case(
            (InboxMessage.sequence == 3, PAYMENT_CAPTURE), else_=PAYMENT_REFUND
        )
        predecessor_processed = (
            select(previous.message_id)
            .where(
                previous.order_id == InboxMessage.order_id,
                previous.message_type == predecessor_type,
                previous.sequence == InboxMessage.sequence - 1,
                previous.processed_at.is_not(None),
            )
            .exists()
        )
        statement = (
            select(InboxMessage)
            .where(
                *policy.ready(),
                InboxMessage.message_type == PAYMENT_REFUND,
                InboxMessage.sequence >= 3,
                predecessor_processed,
                ~policy.earlier_failure(stream="payments"),
            )
            .order_by(InboxMessage.received_at, InboxMessage.message_id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        message = (await session.scalars(statement)).one_or_none()
        if message is None:
            return False

        async with policy.attempt(session, message):
            payload = RefundPaymentPayload.model_validate(message.payload)
            if payload.order_id != message.order_id:
                raise ValueError("Payload order_id must match the Inbox message")

            _call_provider()
            await refund_payment(session, payload, sequence=message.sequence)
    return True


async def _process_authorized_operation(
    session: AsyncSession,
    message_type: str,
    schema: type[PaymentCommand],
    apply_operation: Callable[[AsyncSession, PaymentCommand, PaymentOperation], Awaitable[None]],
    *,
    sequence: int = 2,
) -> bool:
    async with session.begin():
        previous = aliased(InboxMessage)
        processed_authorization_exists = (
            select(previous.message_id)
            .where(
                previous.order_id == InboxMessage.order_id,
                previous.message_type == PAYMENT_AUTHORIZE,
                previous.sequence == 1,
                previous.processed_at.is_not(None),
            )
            .exists()
        )
        statement = (
            select(InboxMessage)
            .where(
                *policy.ready(),
                InboxMessage.message_type == message_type,
                InboxMessage.sequence == sequence,
                processed_authorization_exists,
            )
            .order_by(InboxMessage.received_at, InboxMessage.message_id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        # Capture compensation can close a capture before the capture command is handled.
        if message_type != PAYMENT_COMPENSATE_CAPTURE:
            statement = statement.where(~policy.earlier_failure(stream="payments"))
        message = (await session.scalars(statement)).one_or_none()
        if message is None:
            return False

        async with policy.attempt(session, message):
            payload = schema.model_validate(message.payload)
            if payload.order_id != message.order_id:
                raise ValueError("Payload order_id must match the Inbox message")

            authorization_query = (
                select(PaymentOperation)
                .where(
                    PaymentOperation.order_id == payload.order_id,
                    PaymentOperation.kind == PaymentOperationKind.AUTHORIZE,
                    PaymentOperation.status == PaymentOperationStatus.SUCCEEDED,
                )
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            authorization = (await session.scalars(authorization_query)).one_or_none()
            if authorization is None:
                raise ValueError("Payment operation requires a successful authorization")

            _call_provider()
            await apply_operation(session, payload, authorization)
    return True


async def main() -> None:
    callback_latency()
    configure_tracing()
    logging.basicConfig(level=logging.INFO)
    mock_decline = environ.get("PAYMENTS_MOCK_DECLINE_AUTHORIZATION", "0")
    if mock_decline not in {"0", "1"}:
        raise ValueError("PAYMENTS_MOCK_DECLINE_AUTHORIZATION must be 0 or 1")
    decline = mock_decline == "1"
    mock_capture_decline = environ.get("PAYMENTS_MOCK_DECLINE_CAPTURE", "0")
    if mock_capture_decline not in {"0", "1"}:
        raise ValueError("PAYMENTS_MOCK_DECLINE_CAPTURE must be 0 or 1")
    timeout_percent = int(environ.get("PAYMENTS_CAPTURE_TIMEOUT_PERCENT", "0"))
    if not 0 <= timeout_percent <= 100:
        raise ValueError("PAYMENTS_CAPTURE_TIMEOUT_PERCENT must be between 0 and 100")
    authorize_timeout_percent = int(environ.get("PAYMENTS_AUTHORIZE_TIMEOUT_PERCENT", "0"))
    if not 0 <= authorize_timeout_percent <= 100:
        raise ValueError("PAYMENTS_AUTHORIZE_TIMEOUT_PERCENT must be between 0 and 100")
    while True:
        try:
            async with session_factory()() as session:
                authorization_processed = await process_pending_authorization(
                    session, decline=decline,
                    callback_delay=timedelta(seconds=40) if random() * 100 < authorize_timeout_percent else None,
                )
                compensation_processed = await process_pending_capture_compensation(session)
                capture_processed = await process_pending_capture(
                    session, decline=mock_capture_decline == "1",
                    callback_delay=timedelta(seconds=40) if random() * 100 < timeout_percent else None,
                )
                void_processed = await process_pending_void(session)
                refund_processed = await process_pending_refund(session)
                if (
                    authorization_processed or compensation_processed or capture_processed
                    or void_processed or refund_processed
                ):
                    continue
        except (SQLAlchemyError, ValueError):
            logger.exception("Payment command processing failed; will retry")
            await asyncio.sleep(1)
            continue
        await asyncio.sleep(0.25)


if __name__ == "__main__":
    asyncio.run(main())
