import asyncio
import logging
from collections import Counter
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Literal
from uuid import uuid4

from opentelemetry.trace import SpanKind
from shopflow_common.commands import AuthorizePaymentPayload
from shopflow_common.order_events import (
    ORDER_CANCELLED,
    ORDER_CONFIRMED,
    OrderCancelledPayload,
    OrderConfirmedPayload,
)
from shopflow_common.payment_events import (
    PAYMENT_AUTHORIZE,
    PAYMENT_AUTHORIZATION_FAILED,
    PAYMENT_AUTHORIZATION_REJECTED,
    PAYMENT_AUTHORIZED,
    PAYMENT_CAPTURE,
    PAYMENT_CAPTURE_REJECTED,
    PAYMENT_CAPTURED,
    PAYMENT_COMPENSATE_CAPTURE,
    PAYMENT_REFUND_REJECTED,
    PAYMENT_REFUNDED,
    PAYMENT_VOID,
    PAYMENT_VOIDED,
    CapturePaymentPayload,
    CompensateCapturePayload,
    PaymentAuthorizationFailedPayload,
    PaymentAuthorizationRejectedPayload,
    PaymentAuthorizedPayload,
    PaymentCaptureRejectedPayload,
    PaymentCapturedPayload,
    PaymentRefundRejectedPayload,
    PaymentRefundedPayload,
    PaymentVoidedPayload,
    VoidPaymentPayload,
)
from shopflow_common.stock_events import (
    CONFIRM_RESERVATION,
    RELEASE_RESERVATION,
    RESTORE_RESERVATION,
    STOCK_CONFIRMED,
    STOCK_CONFIRMATION_REJECTED,
    STOCK_REJECTED,
    STOCK_RELEASE_REJECTED,
    STOCK_RELEASED,
    STOCK_RESERVED,
    STOCK_RESTORE_REJECTED,
    STOCK_RESTORED,
    ConfirmReservationPayload,
    ReleaseReservationPayload,
    RestoreReservationPayload,
    StockConfirmationRejectedPayload,
    StockConfirmedPayload,
    StockRejectedPayload,
    StockReleaseRejectedPayload,
    StockReleasedPayload,
    StockReservedPayload,
    StockRestoreRejectedPayload,
    StockRestoredPayload,
)
from shopflow_common.telemetry import configure_tracing, message_span
from shopflow_common.worker import run_processors
from sqlalchemy import String, cast, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute, aliased

from app.db import session_factory
from app.inbox_retry import policy
from app.models import InboxMessage, Order, OrderItem, OrderSaga, OutboxMessage

logger = logging.getLogger(__name__)

STOCK_RESULT_TYPES = (STOCK_RESERVED, STOCK_REJECTED)
AUTHORIZATION_RESULT_TYPES = (PAYMENT_AUTHORIZED, PAYMENT_AUTHORIZATION_REJECTED, PAYMENT_AUTHORIZATION_FAILED)
CAPTURE_RESULT_TYPES = (PAYMENT_CAPTURED, PAYMENT_CAPTURE_REJECTED)
PAYMENT_TIMEOUT = timedelta(seconds=30)


async def process_pending_stock_result(session: AsyncSession) -> bool:
    return await _process_pending_result(session, STOCK_RESULT_TYPES, apply_stock_result)


async def process_pending_payment_result(session: AsyncSession) -> bool:
    return await _process_pending_result(
        session,
        AUTHORIZATION_RESULT_TYPES,
        apply_payment_result,
    )


async def process_expired_authorization(session: AsyncSession) -> bool:
    async with session.begin():
        saga = await _load_expired_payment_step(
            session, step="AWAITING_AUTHORIZATION", deadline=OrderSaga.authorization_deadline_at,
            result_types=AUTHORIZATION_RESULT_TYPES, sequence=1,
        )
        if saga is None:
            return False

        headers = await _payment_command_trace(session, saga)
        with message_span("saga.authorization_timeout", headers, kind=SpanKind.INTERNAL):
            _start_authorization_timeout(session, saga)
            await session.flush()
    return True


async def process_expired_capture(session: AsyncSession) -> bool:
    async with session.begin():
        saga = await _load_expired_payment_step(
            session, step="AWAITING_CAPTURE", deadline=OrderSaga.capture_deadline_at,
            result_types=CAPTURE_RESULT_TYPES, sequence=2,
        )
        if saga is None:
            return False

        headers = await _payment_command_trace(session, saga)
        with message_span("saga.capture_timeout", headers, kind=SpanKind.INTERNAL):
            order = await session.get_one(Order, saga.order_id)
            _start_capture_compensation(session, order, saga, reason="capture_timeout")
            await session.flush()
    return True


async def _payment_command_trace(session: AsyncSession, saga: OrderSaga) -> dict[str, str] | None:
    if saga.expected_operation_id is None:
        return None
    command = await session.get(OutboxMessage, saga.expected_operation_id)
    return command.trace_headers if command is not None else None


async def _load_expired_payment_step(
    session: AsyncSession,
    *,
    step: str,
    deadline: InstrumentedAttribute[datetime | None],
    result_types: tuple[str, ...],
    sequence: int,
) -> OrderSaga | None:
    # A response received before the deadline can still be waiting in Inbox after a restart.
    timely_response_exists = (
        select(InboxMessage.message_id)
        .where(
            InboxMessage.order_id == OrderSaga.order_id,
            InboxMessage.message_type.in_(result_types),
            InboxMessage.sequence == sequence,
            InboxMessage.processed_at.is_(None),
            # A dead-lettered response must not postpone the compensation forever.
            InboxMessage.dead_lettered_at.is_(None),
            InboxMessage.received_at <= deadline,
            InboxMessage.payload["operation_id"].as_string()
            == cast(OrderSaga.expected_operation_id, String),
        )
        .exists()
    )
    statement = (
        select(OrderSaga)
        .where(OrderSaga.step == step, deadline <= func.now(), ~timely_response_exists)
        .order_by(deadline, OrderSaga.order_id)
        .limit(1)
        .with_for_update(skip_locked=True)
        .execution_options(populate_existing=True)
    )
    return (await session.scalars(statement)).one_or_none()


async def process_pending_stock_confirmation(session: AsyncSession) -> bool:
    return await _process_pending_result(
        session,
        (STOCK_CONFIRMED, STOCK_CONFIRMATION_REJECTED),
        apply_stock_confirmation,
        sequence=2,
        predecessor_types=(STOCK_RESERVED,),
    )


async def process_pending_payment_capture(session: AsyncSession) -> bool:
    return await _process_pending_result(
        session,
        CAPTURE_RESULT_TYPES,
        apply_payment_capture,
        sequence=2,
        predecessor_types=(PAYMENT_AUTHORIZED,),
    )


async def process_pending_payment_void(session: AsyncSession) -> bool:
    return await _process_pending_result(
        session,
        (PAYMENT_VOIDED,),
        apply_payment_void,
        sequence=2,
        predecessor_types=(PAYMENT_AUTHORIZED,),
    )


async def process_pending_capture_compensation(session: AsyncSession) -> bool:
    return await _process_pending_result(
        session, (PAYMENT_VOIDED, PAYMENT_REFUNDED, PAYMENT_REFUND_REJECTED),
        apply_capture_compensation, sequence=3, predecessor_types=CAPTURE_RESULT_TYPES,
    )


async def process_pending_stock_restore(session: AsyncSession) -> bool:
    return await _process_pending_result(
        session, (STOCK_RESTORED, STOCK_RESTORE_REJECTED),
        apply_stock_restore, sequence=3, predecessor_types=(STOCK_CONFIRMED,),
    )


async def process_pending_stock_release(
    session: AsyncSession, *, sequence: Literal[2, 3] = 3
) -> bool:
    return await _process_pending_result(
        session,
        (STOCK_RELEASED, STOCK_RELEASE_REJECTED),
        apply_stock_release,
        sequence=sequence,
        predecessor_types=(STOCK_RESERVED if sequence == 2 else STOCK_CONFIRMATION_REJECTED,),
    )


async def _process_pending_result(
    session: AsyncSession,
    message_types: tuple[str, ...],
    apply_result: Callable[[AsyncSession, InboxMessage, OrderSaga], Awaitable[None]],
    *,
    sequence: int = 1,
    predecessor_types: tuple[str, ...] = (),
) -> bool:
    async with session.begin():
        inbox_query = (
            select(InboxMessage)
            .where(
                *policy.ready(),
                InboxMessage.message_type.in_(message_types),
                InboxMessage.sequence == sequence,
            )
            .order_by(InboxMessage.received_at, InboxMessage.message_id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        if predecessor_types:
            previous = aliased(InboxMessage)
            stream = message_types[0].split(".", 1)[0]
            inbox_query = inbox_query.where(
                select(previous.message_id)
                .where(
                    previous.order_id == InboxMessage.order_id,
                    previous.message_type.in_(predecessor_types),
                    previous.sequence == sequence - 1,
                    previous.processed_at.is_not(None),
                )
                .exists(),
                ~policy.earlier_failure(stream=stream),
            )

        message = (await session.scalars(inbox_query)).one_or_none()
        if message is None:
            return False

        async with policy.attempt(session, message):
            saga_query = (
                select(OrderSaga)
                .where(OrderSaga.order_id == message.order_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            saga = (await session.scalars(saga_query)).one()
            await apply_result(session, message, saga)
    return True


async def apply_payment_capture(
    session: AsyncSession, message: InboxMessage, saga: OrderSaga
) -> None:
    result: PaymentCapturedPayload | PaymentCaptureRejectedPayload
    if message.message_type == PAYMENT_CAPTURE_REJECTED:
        result = PaymentCaptureRejectedPayload.model_validate(message.payload)
    else:
        result = PaymentCapturedPayload.model_validate(message.payload)
    if result.order_id != saga.order_id:
        raise ValueError("Payment capture order_id must match the Saga")
    if saga.step != "AWAITING_CAPTURE":
        return
    if result.operation_id != saga.expected_operation_id:
        return
    order = await session.get_one(Order, saga.order_id)
    if result.amount_minor != order.total_minor:
        raise ValueError("Captured amount must match the order total")

    if isinstance(result, PaymentCaptureRejectedPayload):
        _start_capture_compensation(session, order, saga, reason=result.reason)
        return
    deadline = saga.capture_deadline_at
    if deadline is not None and message.received_at > deadline:
        _start_capture_compensation(session, order, saga, reason="capture_timeout")
        return

    order.status = "CONFIRMED"
    saga.step = "CONFIRMED"
    saga.expected_operation_id = None
    saga.capture_deadline_at = None
    saga.history = [
        *saga.history,
        {
            "event": message.message_type,
            "operation_id": str(result.operation_id),
            "step": saga.step,
            "at": datetime.now(UTC).isoformat(),
        },
    ]
    confirmation = OrderConfirmedPayload(
        order_id=order.id, user_id=order.user_id, total_minor=result.amount_minor
    )
    session.add(
        OutboxMessage(
            message_id=uuid4(),
            order_id=order.id,
            destination="notifications",
            message_type=ORDER_CONFIRMED,
            sequence=1,
            payload=confirmation.model_dump(mode="json"),
        )
    )


async def apply_stock_confirmation(
    session: AsyncSession, message: InboxMessage, saga: OrderSaga
) -> None:
    result: StockConfirmedPayload | StockConfirmationRejectedPayload
    if message.message_type == STOCK_CONFIRMATION_REJECTED:
        result = StockConfirmationRejectedPayload.model_validate(message.payload)
    else:
        result = StockConfirmedPayload.model_validate(message.payload)
    if result.order_id != saga.order_id:
        raise ValueError("Stock confirmation order_id must match the Saga")
    if saga.step != "AWAITING_STOCK_CONFIRMATION":
        return
    if result.operation_id != saga.expected_operation_id:
        return

    order = await session.get_one(Order, saga.order_id)
    amount_minor = order.total_minor
    if amount_minor is None:
        raise ValueError("A payment command requires a saved order total")

    operation_id = uuid4()
    entry = {
        "event": message.message_type,
        "operation_id": str(result.operation_id),
        "at": datetime.now(UTC).isoformat(),
    }
    command: CapturePaymentPayload | VoidPaymentPayload
    if isinstance(result, StockConfirmationRejectedPayload):
        command = VoidPaymentPayload(
            order_id=order.id, operation_id=operation_id, amount_minor=amount_minor
        )
        command_type = PAYMENT_VOID
        saga.step = "AWAITING_VOID"
        entry["reason"] = result.reason
    else:
        command = CapturePaymentPayload(
            order_id=order.id, operation_id=operation_id, amount_minor=amount_minor
        )
        command_type = PAYMENT_CAPTURE
        saga.step = "AWAITING_CAPTURE"
        saga.capture_deadline_at = await _payment_deadline(session)
    saga.expected_operation_id = command.operation_id
    saga.history = [*saga.history, {**entry, "step": saga.step}]
    session.add(
        OutboxMessage(
            message_id=command.operation_id,
            order_id=order.id,
            destination="payments",
            message_type=command_type,
            sequence=2,
            payload=command.model_dump(mode="json"),
        )
    )


async def apply_payment_void(
    session: AsyncSession, message: InboxMessage, saga: OrderSaga
) -> None:
    result = PaymentVoidedPayload.model_validate(message.payload)
    if result.order_id != saga.order_id:
        raise ValueError("Payment void order_id must match the Saga")
    late_authorization_void = result.operation_id == saga.late_authorization_void_id
    if not late_authorization_void and (
        saga.step != "AWAITING_VOID" or result.operation_id != saga.expected_operation_id
    ):
        return

    order = await session.get_one(Order, saga.order_id)
    if result.amount_minor != order.total_minor:
        raise ValueError("Voided amount must match the order total")

    if late_authorization_void:
        # The order may already be CANCELLED: this only releases the late hold on the money.
        saga.late_authorization_void_id = None
    else:
        _queue_stock_release(session, saga, sequence=3)

    saga.history = [
        *saga.history,
        {
            "event": message.message_type,
            "operation_id": str(result.operation_id),
            "step": saga.step,
            "at": datetime.now(UTC).isoformat(),
        },
    ]


async def apply_stock_release(
    session: AsyncSession, message: InboxMessage, saga: OrderSaga
) -> None:
    result: StockReleasedPayload | StockReleaseRejectedPayload
    if message.message_type == STOCK_RELEASE_REJECTED:
        result = StockReleaseRejectedPayload.model_validate(message.payload)
    else:
        result = StockReleasedPayload.model_validate(message.payload)
    if result.order_id != saga.order_id:
        raise ValueError("Stock release order_id must match the Saga")
    if (
        saga.step != "AWAITING_STOCK_RELEASE"
        or result.operation_id != saga.expected_operation_id
    ):
        return

    entry = {
        "event": message.message_type,
        "operation_id": str(result.operation_id),
        "at": datetime.now(UTC).isoformat(),
    }
    if isinstance(result, StockReleaseRejectedPayload):
        saga.step = "STOCK_RELEASE_REJECTED"
        entry["reason"] = result.reason
    else:
        order = await session.get_one(Order, saga.order_id)
        _complete_cancellation_if_ready(session, order, saga)

    saga.history = [*saga.history, {**entry, "step": saga.step}]


async def apply_stock_restore(
    session: AsyncSession, message: InboxMessage, saga: OrderSaga
) -> None:
    if saga.step != "AWAITING_STOCK_RESTORE":
        return
    result: StockRestoredPayload | StockRestoreRejectedPayload
    if message.message_type == STOCK_RESTORE_REJECTED:
        result = StockRestoreRejectedPayload.model_validate(message.payload)
    else:
        result = StockRestoredPayload.model_validate(message.payload)
    if result.order_id != saga.order_id:
        raise ValueError("Stock restore order_id must match the Saga")
    if result.operation_id != saga.expected_operation_id:
        return

    entry = {
        "event": message.message_type,
        "operation_id": str(result.operation_id),
        "at": datetime.now(UTC).isoformat(),
    }
    if isinstance(result, StockRestoreRejectedPayload):
        saga.step = "STOCK_RESTORE_REJECTED"
        entry["reason"] = result.reason
    else:
        order = await session.get_one(Order, saga.order_id)
        _complete_cancellation_if_ready(session, order, saga)
    saga.history = [*saga.history, {**entry, "step": saga.step}]


async def apply_capture_compensation(
    session: AsyncSession, message: InboxMessage, saga: OrderSaga
) -> None:
    if saga.capture_compensation_id is None:
        return
    result: PaymentVoidedPayload | PaymentRefundedPayload | PaymentRefundRejectedPayload
    if message.message_type == PAYMENT_REFUND_REJECTED:
        result = PaymentRefundRejectedPayload.model_validate(message.payload)
    elif message.message_type == PAYMENT_REFUNDED:
        result = PaymentRefundedPayload.model_validate(message.payload)
    else:
        result = PaymentVoidedPayload.model_validate(message.payload)
    if result.order_id != saga.order_id:
        raise ValueError("Capture compensation order_id must match the Saga")
    operation_id = str(result.operation_id)
    if result.operation_id != saga.capture_compensation_id:
        return

    order = await session.get_one(Order, saga.order_id)
    refunded = isinstance(result, PaymentRefundedPayload)
    # A refund may cover only the remainder when part was already returned earlier.
    if refunded and not 0 < result.amount_minor <= order.total_minor:
        raise ValueError("Refunded amount must not exceed the order total")
    if not refunded and result.amount_minor != order.total_minor:
        raise ValueError("Compensated amount must match the order total")
    entry = {
        "event": message.message_type,
        "operation_id": operation_id,
        "at": datetime.now(UTC).isoformat(),
    }
    saga.capture_compensation_id = None
    refund_rejected = isinstance(result, PaymentRefundRejectedPayload)
    if refund_rejected:
        entry["reason"] = result.reason
    if saga.step == "AWAITING_CAPTURE_COMPENSATION":
        _complete_cancellation_if_ready(session, order, saga, refund_rejected=refund_rejected)
    saga.history = [*saga.history, {**entry, "step": saga.step}]


async def apply_payment_result(
    session: AsyncSession, message: InboxMessage, saga: OrderSaga
) -> None:
    if saga.step != "AWAITING_AUTHORIZATION" and saga.timed_out_authorization_id is None:
        return

    result: PaymentAuthorizedPayload | PaymentAuthorizationRejectedPayload | PaymentAuthorizationFailedPayload
    if message.message_type == PAYMENT_AUTHORIZATION_FAILED:
        result = PaymentAuthorizationFailedPayload.model_validate(message.payload)
    elif message.message_type == PAYMENT_AUTHORIZATION_REJECTED:
        result = PaymentAuthorizationRejectedPayload.model_validate(message.payload)
    else:
        result = PaymentAuthorizedPayload.model_validate(message.payload)
    if result.order_id != saga.order_id:
        raise ValueError("Payment result order_id must match the Saga")
    authorization_id = saga.timed_out_authorization_id or saga.expected_operation_id
    if result.operation_id != authorization_id:
        return

    order = await session.get_one(Order, saga.order_id)
    if result.amount_minor != order.total_minor:
        raise ValueError("Authorization amount must match the order total")

    deadline = saga.authorization_deadline_at
    if deadline is not None and message.received_at > deadline:
        _start_authorization_timeout(session, saga)

    entry = {
        "event": message.message_type,
        "operation_id": str(result.operation_id),
        "at": datetime.now(UTC).isoformat(),
    }
    if isinstance(result, (PaymentAuthorizationRejectedPayload, PaymentAuthorizationFailedPayload)):
        entry["reason"] = result.reason

    if saga.timed_out_authorization_id is not None:
        saga.timed_out_authorization_id = None
        if isinstance(result, PaymentAuthorizedPayload):
            _queue_late_authorization_void(session, saga, result)
    else:
        saga.authorization_deadline_at = None
        if isinstance(result, (PaymentAuthorizationRejectedPayload, PaymentAuthorizationFailedPayload)):
            _queue_stock_release(session, saga, sequence=2)
        else:
            _queue_stock_confirmation(session, saga)

    saga.history = [*saga.history, {**entry, "step": saga.step}]


def _start_authorization_timeout(session: AsyncSession, saga: OrderSaga) -> None:
    authorization_id = saga.expected_operation_id
    if authorization_id is None:
        raise ValueError("Authorization timeout requires the original operation ID")

    saga.authorization_deadline_at = None
    saga.timed_out_authorization_id = authorization_id
    _queue_stock_release(session, saga, sequence=2)
    saga.history = [
        *saga.history,
        {
            "event": "payment.authorization_timeout",
            "reason": "authorization_timeout",
            "operation_id": str(authorization_id),
            "step": saga.step,
            "at": datetime.now(UTC).isoformat(),
        },
    ]


async def _payment_deadline(session: AsyncSession) -> datetime:
    # clock_timestamp(), unlike now(), does not freeze at the start of a slow transaction.
    now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
    return now + PAYMENT_TIMEOUT


def _complete_cancellation_if_ready(
    session: AsyncSession, order: Order, saga: OrderSaga, *, refund_rejected: bool | None = None,
) -> None:
    """Cancel once stock and captured money are back.

    A timed-out authorization does not hold the order: if it succeeds later,
    `timed_out_authorization_id` still makes the Saga void it automatically.
    """
    saga.expected_operation_id = None
    if refund_rejected is None:
        refund_rejected = any(item.get("event") == PAYMENT_REFUND_REJECTED for item in saga.history)
    if saga.capture_compensation_id is not None:
        saga.step = "AWAITING_CAPTURE_COMPENSATION"
    elif refund_rejected:
        saga.step = "CAPTURE_REFUND_REJECTED"
    else:
        _cancel(session, order, saga)


def _cancel(session: AsyncSession, order: Order, saga: OrderSaga, *, reason: str | None = None) -> None:
    """Finish the Saga as CANCELLED and tell the customer why."""
    if reason is None:
        # The first recorded reason is the failure that started the compensation.
        reason = next((item["reason"] for item in saga.history if item.get("reason")), "cancelled")
    order.status = "CANCELLED"
    order.cancellation_reason = reason
    saga.step = "CANCELLED"
    saga.expected_operation_id = None
    event = OrderCancelledPayload(order_id=order.id, user_id=order.user_id, reason=reason)
    session.add(
        OutboxMessage(
            message_id=uuid4(),
            order_id=order.id,
            destination="notifications",
            message_type=ORDER_CANCELLED,
            sequence=1,
            payload=event.model_dump(mode="json"),
        )
    )


def _start_capture_compensation(
    session: AsyncSession, order: Order, saga: OrderSaga, *, reason: str
) -> None:
    capture_id = saga.expected_operation_id
    if capture_id is None or order.total_minor is None:
        raise ValueError("Capture compensation requires the capture ID and the order total")

    restore = RestoreReservationPayload(order_id=order.id, operation_id=uuid4())
    payment = CompensateCapturePayload(
        order_id=order.id, operation_id=uuid4(), capture_operation_id=capture_id,
        amount_minor=order.total_minor,
    )
    saga.capture_deadline_at = None
    saga.step = "AWAITING_STOCK_RESTORE"
    saga.expected_operation_id = restore.operation_id
    saga.capture_compensation_id = payment.operation_id
    saga.history = [
        *saga.history,
        {
            "event": "payment.capture_timeout" if reason == "capture_timeout" else PAYMENT_CAPTURE_REJECTED,
            "reason": reason,
            "operation_id": str(capture_id),
            "step": saga.step,
            "at": datetime.now(UTC).isoformat(),
        },
    ]
    session.add_all([
        OutboxMessage(
            message_id=restore.operation_id,
            order_id=order.id,
            destination="catalog",
            message_type=RESTORE_RESERVATION,
            sequence=3,
            payload=restore.model_dump(mode="json"),
        ),
        OutboxMessage(
            message_id=payment.operation_id,
            order_id=order.id,
            destination="payments",
            message_type=PAYMENT_COMPENSATE_CAPTURE,
            sequence=3,
            payload=payment.model_dump(mode="json"),
        ),
    ])


def _queue_late_authorization_void(
    session: AsyncSession, saga: OrderSaga, authorization: PaymentAuthorizedPayload
) -> None:
    command = VoidPaymentPayload(
        order_id=saga.order_id, operation_id=uuid4(), amount_minor=authorization.amount_minor
    )
    saga.late_authorization_void_id = command.operation_id
    session.add(
        OutboxMessage(
            message_id=command.operation_id,
            order_id=saga.order_id,
            destination="payments",
            message_type=PAYMENT_VOID,
            sequence=2,
            payload=command.model_dump(mode="json"),
        )
    )


def _queue_stock_release(
    session: AsyncSession, saga: OrderSaga, *, sequence: Literal[2, 3]
) -> None:
    command = ReleaseReservationPayload(order_id=saga.order_id, operation_id=uuid4())
    saga.step = "AWAITING_STOCK_RELEASE"
    saga.expected_operation_id = command.operation_id
    session.add(
        OutboxMessage(
            message_id=command.operation_id,
            order_id=saga.order_id,
            destination="catalog",
            message_type=RELEASE_RESERVATION,
            sequence=sequence,
            payload=command.model_dump(mode="json"),
        )
    )


def _queue_stock_confirmation(session: AsyncSession, saga: OrderSaga) -> None:
    command = ConfirmReservationPayload(order_id=saga.order_id, operation_id=uuid4())
    saga.step = "AWAITING_STOCK_CONFIRMATION"
    saga.expected_operation_id = command.operation_id
    session.add(
        OutboxMessage(
            message_id=command.operation_id,
            order_id=saga.order_id,
            destination="catalog",
            message_type=CONFIRM_RESERVATION,
            sequence=2,
            payload=command.model_dump(mode="json"),
        )
    )


async def apply_stock_result(
    session: AsyncSession, message: InboxMessage, saga: OrderSaga
) -> None:
    if saga.step != "AWAITING_RESERVATION":
        return

    result: StockReservedPayload | StockRejectedPayload
    if message.message_type == STOCK_REJECTED:
        result = StockRejectedPayload.model_validate(message.payload)
    else:
        result = StockReservedPayload.model_validate(message.payload)

    if result.order_id != saga.order_id:
        raise ValueError("Stock result order_id must match the Saga")
    if result.operation_id != saga.expected_operation_id:
        return

    order = await session.get_one(Order, saga.order_id)
    entry = {
        "event": message.message_type,
        "operation_id": str(result.operation_id),
        "at": datetime.now(UTC).isoformat(),
    }
    if isinstance(result, StockRejectedPayload):
        _cancel(session, order, saga, reason=result.reason)
        entry["reason"] = result.reason
    else:
        await _queue_authorization(session, order, saga, result)

    saga.history = [*saga.history, {**entry, "step": saga.step}]


async def _queue_authorization(
    session: AsyncSession,
    order: Order,
    saga: OrderSaga,
    result: StockReservedPayload,
) -> None:
    quantities: Counter[int] = Counter()
    unit_prices: dict[int, int] = {}
    for allocation in result.allocations:
        product_id = allocation.product_id
        price = unit_prices.setdefault(product_id, allocation.unit_price_minor)
        if price != allocation.unit_price_minor:
            raise ValueError(f"Stock result has conflicting prices for product {product_id}")
        quantities[product_id] += allocation.quantity

    items = [
        OrderItem(
            order_id=order.id,
            product_id=product_id,
            quantity=quantity,
            unit_price_minor=unit_prices[product_id],
        )
        for product_id, quantity in quantities.items()
    ]
    total_minor = sum(item.quantity * item.unit_price_minor for item in items)
    order.total_minor = total_minor
    session.add_all(items)

    operation_id = uuid4()
    saga.step = "AWAITING_AUTHORIZATION"
    saga.expected_operation_id = operation_id
    saga.authorization_deadline_at = await _payment_deadline(session)
    session.add(
        OutboxMessage(
            message_id=operation_id,
            order_id=order.id,
            destination="payments",
            message_type=PAYMENT_AUTHORIZE,
            sequence=1,
            payload=AuthorizePaymentPayload(
                order_id=order.id, operation_id=operation_id, amount_minor=total_minor
            ).model_dump(mode="json"),
        )
    )


async def process_pending_early_stock_release(session: AsyncSession) -> bool:
    return await process_pending_stock_release(session, sequence=2)


PROCESSORS = (
    process_pending_stock_result,
    process_pending_payment_result,
    process_expired_authorization,
    process_pending_stock_confirmation,
    process_pending_payment_capture,
    process_expired_capture,
    process_pending_payment_void,
    process_pending_early_stock_release,
    process_pending_stock_release,
    process_pending_stock_restore,
    process_pending_capture_compensation,
)


async def main() -> None:
    configure_tracing()
    logging.basicConfig(level=logging.INFO)
    await run_processors(session_factory(), PROCESSORS, logger)


if __name__ == "__main__":
    asyncio.run(main())
