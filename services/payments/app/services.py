"""Payments use cases for authorization, capture, void, and refund."""

from datetime import timedelta
from os import environ
from uuid import uuid4

from shopflow_common.messaging import MessageEnvelope
from shopflow_common.payment_events import (
    PAYMENT_AUTHORIZE,
    PAYMENT_CAPTURE,
    PAYMENT_VOID,
    PAYMENT_REFUND,
    PAYMENT_AUTHORIZATION_FAILED,
    PAYMENT_AUTHORIZATION_REJECTED,
    PAYMENT_AUTHORIZED,
    PAYMENT_CAPTURE_REJECTED,
    PAYMENT_CAPTURED,
    PAYMENT_REFUND_REJECTED,
    PAYMENT_REFUNDED,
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
    RefundPaymentPayload,
    VoidPaymentPayload,
)
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.enums import PaymentOperationKind, PaymentOperationStatus
from app.latency import callback_latency
from app.models import InboxMessage, OutboxMessage, PaymentOperation, PaymentRequest
from app.schemas import AuthorizePaymentPayload, PaymentAccepted, PaymentServerError, PaymentSubmission


async def store_payment_command(
    session: AsyncSession,
    envelope: MessageEnvelope,
    payload: (
        AuthorizePaymentPayload
        | CapturePaymentPayload
        | CompensateCapturePayload
        | VoidPaymentPayload
        | RefundPaymentPayload
    ),
) -> None:
    async with session.begin():
        await _insert_command(session, envelope, payload.model_dump(mode="json"))


class PaymentRequestConflict(ValueError):
    pass


async def _insert_command(session: AsyncSession, envelope: MessageEnvelope, data: dict) -> bool:
    """Return the persisted mock error decision for this command, including redeliveries."""
    percent = int(environ.get("PAYMENTS_AUTHORIZE_500_PERCENT", "0"))
    if not 0 <= percent <= 100:
        raise ValueError("PAYMENTS_AUTHORIZE_500_PERCENT must be between 0 and 100")
    failed = envelope.message_type == PAYMENT_AUTHORIZE and envelope.message_id.int % 100 < percent
    fields = {
        "order_id": envelope.order_id,
        "message_type": envelope.message_type,
        "sequence": envelope.sequence,
        "payload": data,
    }
    inserted = await session.scalar(
        insert(InboxMessage).values(message_id=envelope.message_id, authorization_error=failed, **fields)
        .on_conflict_do_nothing().returning(InboxMessage.message_id)
    )
    if inserted is None:
        previous = await session.get(InboxMessage, envelope.message_id)
        if previous is None:
            raise PaymentRequestConflict("This order already has a command of this kind")
        if any(getattr(previous, key) != value for key, value in fields.items()):
            raise PaymentRequestConflict("Operation ID was reused with different payment data")
        return previous.authorization_error
    return failed


async def submit_payment(
    session: AsyncSession, client_id: str, key: str, action: str, body: PaymentSubmission
) -> PaymentAccepted | PaymentServerError:
    message_type, default_sequence = {
        "authorize": (PAYMENT_AUTHORIZE, 1), "capture": (PAYMENT_CAPTURE, 2),
        "void": (PAYMENT_VOID, 2), "refund": (PAYMENT_REFUND, 3),
    }[action]
    sequence = body.sequence if body.sequence is not None else default_sequence
    if sequence != default_sequence and not (action == "refund" and sequence > 3):
        raise PaymentRequestConflict("Invalid sequence for this payment command")
    payload = body.model_dump(mode="json", exclude={"sequence"})
    envelope = MessageEnvelope(
        message_id=body.operation_id,
        order_id=body.order_id,
        message_type=message_type,
        sequence=sequence,
        payload=payload,
    )
    command = envelope.model_dump(mode="json")
    receipt = PaymentAccepted(order_id=body.order_id, operation_id=body.operation_id)
    async with session.begin():
        claimed = await session.scalar(
            insert(PaymentRequest)
            .values(client_id=client_id, key=key, command=command, response=receipt.model_dump(mode="json"))
            .on_conflict_do_nothing(index_elements=["client_id", "key"]).returning(PaymentRequest.key)
        )
        if claimed is None:
            previous = await session.get_one(PaymentRequest, (client_id, key))
            if previous.command != command:
                raise PaymentRequestConflict("Idempotency-Key was reused with a different command")
            if "reason" in previous.response:
                return PaymentServerError.model_validate(previous.response)
            return PaymentAccepted.model_validate(previous.response)
        if await _insert_command(session, envelope, payload):
            failure = PaymentServerError(order_id=body.order_id, operation_id=body.operation_id)
            request = await session.get_one(PaymentRequest, (client_id, key))
            request.response = failure.model_dump(mode="json")
            return failure
    return receipt


def _callback_publication_time(minimum: timedelta | None = None):
    delay = max(callback_latency().sample(), minimum or timedelta())
    return func.now() + delay if delay else None


async def authorize_payment(
    session: AsyncSession, payload: AuthorizePaymentPayload, *, decline: bool = False,
    provider_error: bool = False, callback_delay: timedelta | None = None,
) -> None:
    """Persist the mock authorization and its event in the caller's transaction."""
    failed = decline or provider_error
    status = PaymentOperationStatus.FAILED if failed else PaymentOperationStatus.SUCCEEDED
    statement = (
        insert(PaymentOperation)
        .values(
            operation_id=payload.operation_id,
            order_id=payload.order_id,
            amount_minor=payload.amount_minor,
            kind=PaymentOperationKind.AUTHORIZE,
            status=status,
        )
        .on_conflict_do_nothing(index_elements=["operation_id"])
        .returning(PaymentOperation.operation_id)
    )
    inserted = (await session.scalars(statement)).one_or_none()
    if inserted is None:
        existing = await session.get_one(PaymentOperation, payload.operation_id)
        if (
            existing.kind != PaymentOperationKind.AUTHORIZE
            or existing.order_id != payload.order_id
            or existing.amount_minor != payload.amount_minor
        ):
            raise ValueError("Operation ID was reused with different payment data")
        return

    result: PaymentAuthorizedPayload | PaymentAuthorizationRejectedPayload | PaymentAuthorizationFailedPayload
    if provider_error:
        message_type = PAYMENT_AUTHORIZATION_FAILED
        result = PaymentAuthorizationFailedPayload.model_validate(payload.model_dump())
    elif decline:
        message_type = PAYMENT_AUTHORIZATION_REJECTED
        result = PaymentAuthorizationRejectedPayload(
            order_id=payload.order_id,
            operation_id=payload.operation_id,
            amount_minor=payload.amount_minor,
            reason="authorization_declined",
        )
    else:
        message_type = PAYMENT_AUTHORIZED
        result = PaymentAuthorizedPayload(
            order_id=payload.order_id,
            operation_id=payload.operation_id,
            amount_minor=payload.amount_minor,
        )
    session.add(
        OutboxMessage(
            message_id=uuid4(),
            order_id=payload.order_id,
            destination="orders",
            publish_after=_callback_publication_time(callback_delay),
            message_type=message_type,
            sequence=1,
            payload=result.model_dump(mode="json"),
        )
    )


async def capture_payment(
    session: AsyncSession,
    payload: CapturePaymentPayload,
    authorization: PaymentOperation,
    *,
    decline: bool = False,
    callback_delay: timedelta | None = None,
) -> None:
    if payload.amount_minor != authorization.amount_minor:
        raise ValueError("Capture amount must match the authorization amount")

    if await _is_replayed_operation(session, payload, PaymentOperationKind.CAPTURE):
        return
    if await _successful_operation_exists(session, payload.order_id, PaymentOperationKind.VOID):
        raise ValueError("Cannot capture a voided authorization")
    if await _successful_operation_exists(session, payload.order_id, PaymentOperationKind.CAPTURE):
        return

    if decline:
        _record_capture_rejection(
            session,
            PaymentCaptureRejectedPayload(
                order_id=payload.order_id,
                operation_id=payload.operation_id,
                amount_minor=payload.amount_minor,
                reason="capture_declined",
            ),
        )
        return

    result = PaymentCapturedPayload(
        order_id=payload.order_id,
        operation_id=payload.operation_id,
        amount_minor=payload.amount_minor,
    )
    _record_payment_result(
        session, result, kind=PaymentOperationKind.CAPTURE, message_type=PAYMENT_CAPTURED,
        minimum_delay=callback_delay,
    )


async def void_payment(
    session: AsyncSession,
    payload: VoidPaymentPayload,
    authorization: PaymentOperation,
    *,
    sequence: int = 2,
) -> None:
    if payload.amount_minor != authorization.amount_minor:
        raise ValueError("Void amount must match the authorization amount")

    if await _is_replayed_operation(session, payload, PaymentOperationKind.VOID):
        return
    if await _successful_operation_exists(session, payload.order_id, PaymentOperationKind.CAPTURE):
        raise ValueError("Cannot void a captured payment")
    if await _successful_operation_exists(session, payload.order_id, PaymentOperationKind.VOID):
        return

    result = PaymentVoidedPayload(
        order_id=payload.order_id,
        operation_id=payload.operation_id,
        amount_minor=payload.amount_minor,
    )
    _record_payment_result(
        session,
        result,
        kind=PaymentOperationKind.VOID,
        message_type=PAYMENT_VOIDED,
        sequence=sequence,
    )


async def compensate_capture(
    session: AsyncSession, payload: CompensateCapturePayload, authorization: PaymentOperation
) -> None:
    # The worker holds the same authorization lock used by capture_payment.
    if payload.amount_minor != authorization.amount_minor:
        raise ValueError("Compensation amount must match the authorization amount")

    capture = await session.get(PaymentOperation, payload.capture_operation_id)
    if capture is None:
        if await _successful_operation_exists(session, payload.order_id, PaymentOperationKind.CAPTURE):
            raise ValueError("Compensation must refer to the recorded capture")
        _record_capture_rejection(
            session,
            PaymentCaptureRejectedPayload(
                order_id=payload.order_id,
                operation_id=payload.capture_operation_id,
                amount_minor=payload.amount_minor,
                reason="capture_cancelled",
            ),
        )
    elif (
        capture.kind != PaymentOperationKind.CAPTURE
        or capture.order_id != payload.order_id
        or capture.amount_minor != payload.amount_minor
    ):
        raise ValueError("Compensation must match the recorded capture")

    if capture is not None and capture.status == PaymentOperationStatus.SUCCEEDED:
        await refund_remainder(session, payload)
        return

    void = VoidPaymentPayload(
        order_id=payload.order_id,
        operation_id=payload.operation_id,
        amount_minor=payload.amount_minor,
    )
    await void_payment(session, void, authorization, sequence=3)


async def refund_remainder(session: AsyncSession, payload: CompensateCapturePayload) -> None:
    capture = (
        await session.scalars(
            select(PaymentOperation)
            .where(
                PaymentOperation.order_id == payload.order_id,
                PaymentOperation.kind == PaymentOperationKind.CAPTURE,
                PaymentOperation.status == PaymentOperationStatus.SUCCEEDED,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).one_or_none()
    if capture is None:
        raise ValueError("Refund requires a successful capture")

    already_published = await session.scalar(
        select(OutboxMessage.message_id).where(
            OutboxMessage.order_id == payload.order_id,
            OutboxMessage.destination == "orders",
            OutboxMessage.payload["operation_id"].astext == str(payload.operation_id),
        )
    )
    if already_published is not None:
        return

    refunded = await session.scalar(
        select(func.coalesce(func.sum(PaymentOperation.amount_minor), 0)).where(
            PaymentOperation.order_id == payload.order_id,
            PaymentOperation.kind == PaymentOperationKind.REFUND,
            PaymentOperation.status == PaymentOperationStatus.SUCCEEDED,
        )
    )
    remainder = capture.amount_minor - int(refunded or 0)
    last_sequence = await session.scalar(
        select(func.max(OutboxMessage.sequence)).where(
            OutboxMessage.order_id == payload.order_id, OutboxMessage.destination == "orders"
        )
    )
    sequence = max(last_sequence or 0, 2) + 1
    result = PaymentRefundedPayload(
        order_id=payload.order_id,
        operation_id=payload.operation_id,
        amount_minor=remainder if remainder > 0 else capture.amount_minor,
    )
    if remainder > 0:
        _record_payment_result(
            session, result, kind=PaymentOperationKind.REFUND,
            message_type=PAYMENT_REFUNDED, sequence=sequence,
        )
        return
    # Fully refunded already: report completion without moving money again.
    session.add(
        OutboxMessage(
            message_id=uuid4(),
            order_id=payload.order_id,
            destination="orders",
            publish_after=_callback_publication_time(None),
            message_type=PAYMENT_REFUNDED,
            sequence=sequence,
            payload=result.model_dump(mode="json"),
        )
    )


def _record_capture_rejection(
    session: AsyncSession, result: PaymentCaptureRejectedPayload
) -> None:
    _record_payment_result(
        session,
        result,
        kind=PaymentOperationKind.CAPTURE,
        message_type=PAYMENT_CAPTURE_REJECTED,
        status=PaymentOperationStatus.FAILED,
    )


async def refund_payment(
    session: AsyncSession, payload: RefundPaymentPayload, *, sequence: int
) -> None:
    if sequence < 3:
        raise ValueError("Refund sequence must follow capture")

    capture_query = (
        select(PaymentOperation)
        .where(
            PaymentOperation.order_id == payload.order_id,
            PaymentOperation.kind == PaymentOperationKind.CAPTURE,
            PaymentOperation.status == PaymentOperationStatus.SUCCEEDED,
        )
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    capture = (await session.scalars(capture_query)).one_or_none()
    if capture is None:
        raise ValueError("Refund requires a successful capture")

    previous_result = await session.scalar(
        select(OutboxMessage.payload).where(
            OutboxMessage.order_id == payload.order_id,
            OutboxMessage.destination == "orders",
            OutboxMessage.sequence == sequence,
        )
    )
    if await _is_replayed_operation(session, payload, PaymentOperationKind.REFUND):
        if previous_result is None or previous_result["operation_id"] != str(payload.operation_id):
            raise ValueError("Refund operation ID was reused with a different sequence")
        return
    if previous_result is not None:
        raise ValueError("Refund sequence was reused with a different operation ID")

    refunded_amount = await session.scalar(
        select(func.coalesce(func.sum(PaymentOperation.amount_minor), 0)).where(
            PaymentOperation.order_id == payload.order_id,
            PaymentOperation.kind == PaymentOperationKind.REFUND,
            PaymentOperation.status == PaymentOperationStatus.SUCCEEDED,
        )
    )
    result: PaymentRefundedPayload | PaymentRefundRejectedPayload
    if (refunded_amount or 0) + payload.amount_minor > capture.amount_minor:
        message_type = PAYMENT_REFUND_REJECTED
        status = PaymentOperationStatus.FAILED
        result = PaymentRefundRejectedPayload(
            order_id=payload.order_id,
            operation_id=payload.operation_id,
            amount_minor=payload.amount_minor,
            reason="amount_exceeds_captured_balance",
        )
    else:
        message_type = PAYMENT_REFUNDED
        status = PaymentOperationStatus.SUCCEEDED
        result = PaymentRefundedPayload(
            order_id=payload.order_id,
            operation_id=payload.operation_id,
            amount_minor=payload.amount_minor,
        )
    _record_payment_result(
        session,
        result,
        kind=PaymentOperationKind.REFUND,
        message_type=message_type,
        sequence=sequence,
        status=status,
    )


async def _is_replayed_operation(
    session: AsyncSession,
    payload: CapturePaymentPayload | VoidPaymentPayload | RefundPaymentPayload,
    kind: PaymentOperationKind,
) -> bool:
    existing = await session.get(PaymentOperation, payload.operation_id)
    if existing is None:
        return False
    if (
        existing.kind != kind
        or existing.order_id != payload.order_id
        or existing.amount_minor != payload.amount_minor
    ):
        raise ValueError("Operation ID was reused with different payment data")
    return True


async def _successful_operation_exists(
    session: AsyncSession, order_id: int, kind: PaymentOperationKind
) -> bool:
    statement = select(PaymentOperation.operation_id).where(
        PaymentOperation.order_id == order_id,
        PaymentOperation.kind == kind,
        PaymentOperation.status == PaymentOperationStatus.SUCCEEDED,
    )
    return (await session.scalars(statement)).one_or_none() is not None


def _record_payment_result(
    session: AsyncSession,
    result: (
        PaymentCapturedPayload
        | PaymentCaptureRejectedPayload
        | PaymentVoidedPayload
        | PaymentRefundedPayload
        | PaymentRefundRejectedPayload
    ),
    *,
    kind: PaymentOperationKind,
    message_type: str,
    sequence: int = 2,
    minimum_delay: timedelta | None = None,
    status: PaymentOperationStatus = PaymentOperationStatus.SUCCEEDED,
) -> None:
    session.add(
        PaymentOperation(
            operation_id=result.operation_id,
            order_id=result.order_id,
            amount_minor=result.amount_minor,
            kind=kind,
            status=status,
        )
    )
    session.add(
        OutboxMessage(
            message_id=uuid4(),
            order_id=result.order_id,
            destination="orders",
            publish_after=_callback_publication_time(minimum_delay),
            message_type=message_type,
            sequence=sequence,
            payload=result.model_dump(mode="json"),
        )
    )
