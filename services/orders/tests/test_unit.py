"""Saga transition table, without a broker or a database."""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pydantic import ValidationError
from shopflow_common import order_events, payment_events as pay, stock_events as stock

from app.models import Order, OrderSaga
from app.resolve import outstanding_minor
from app.schemas import OrderCreate
from app.worker import (
    _start_authorization_timeout,
    apply_capture_compensation,
    apply_payment_capture,
    apply_payment_result,
    apply_payment_void,
    apply_stock_release,
    apply_stock_restore,
    apply_stock_result,
)


class FakeSession:
    def __init__(self, order):
        self.order, self.added = order, []

    async def get_one(self, _model, _key):
        return self.order

    def add(self, item):
        self.added.append(item)

    def add_all(self, items):
        self.added.extend(items)

    async def execute(self, _statement):
        return SimpleNamespace(scalar_one=lambda: datetime.now(UTC))

    def types(self):
        return [item.message_type for item in self.added]


def saga_at(step, **fields):
    return OrderSaga(order_id=1, step=step, history=[{"step": step}], expected_operation_id=uuid4(), **fields)


def message(message_type, saga, operation_id=None, received_at=None, **payload):
    operation_id = operation_id or saga.expected_operation_id
    payload = {"order_id": 1, "operation_id": str(operation_id), **payload}
    return SimpleNamespace(message_type=message_type, payload=payload, received_at=received_at)


def pending_order(total=None):
    return Order(id=1, user_id=1, status="PENDING", total_minor=total)


async def test_rejected_reservation_cancels_with_a_reason():
    order, saga = pending_order(), saga_at("AWAITING_RESERVATION")
    session = FakeSession(order)
    await apply_stock_result(session, message(stock.STOCK_REJECTED, saga, reason="insufficient_stock"), saga)
    assert (order.status, saga.step) == ("CANCELLED", "CANCELLED")
    assert saga.history[-1]["reason"] == "insufficient_stock"
    assert order.cancellation_reason == "insufficient_stock"
    assert session.types() == [order_events.ORDER_CANCELLED]
    assert session.added[0].payload == {"order_id": 1, "user_id": 1, "reason": "insufficient_stock"}


async def test_failed_authorization_releases_stock_before_cancelling():
    order, saga = pending_order(100), saga_at("AWAITING_AUTHORIZATION")
    session = FakeSession(order)
    await apply_payment_result(session, message(pay.PAYMENT_AUTHORIZATION_FAILED, saga, amount_minor=100), saga)
    assert (order.status, saga.step) == ("PENDING", "AWAITING_STOCK_RELEASE")
    assert [m.message_type for m in session.added] == [stock.RELEASE_RESERVATION]


async def test_rejected_capture_restores_stock_and_compensates_payment():
    order, saga = pending_order(100), saga_at("AWAITING_CAPTURE")
    session = FakeSession(order)
    result = message(pay.PAYMENT_CAPTURE_REJECTED, saga, amount_minor=100, reason="capture_declined")
    await apply_payment_capture(session, result, saga)
    assert saga.step == "AWAITING_STOCK_RESTORE"
    assert [m.message_type for m in session.added] == [stock.RESTORE_RESERVATION, pay.PAYMENT_COMPENSATE_CAPTURE]


async def test_stale_result_changes_nothing():
    order, saga = pending_order(100), saga_at("AWAITING_CAPTURE")
    session = FakeSession(order)
    stale = message(pay.PAYMENT_CAPTURED, saga, amount_minor=100)
    stale.payload["operation_id"] = str(uuid4())
    await apply_payment_capture(session, stale, saga)
    assert saga.step == "AWAITING_CAPTURE" and session.added == []


@pytest.mark.parametrize("item", [{"product_id": 2**31, "quantity": 1}, {"product_id": 1, "quantity": 2**31}])
def test_values_that_catalog_cannot_store_are_rejected_at_the_api(item):
    with pytest.raises(ValidationError):
        OrderCreate(items=[item], latitude=0, longitude=0)


async def released(session, saga):
    await apply_stock_release(session, message(stock.STOCK_RELEASED, saga), saga)


async def test_authorization_timeout_cancels_and_a_late_success_is_voided_afterwards():
    order, saga = pending_order(100), saga_at("AWAITING_AUTHORIZATION")
    authorization_id = saga.expected_operation_id
    session = FakeSession(order)
    _start_authorization_timeout(session, saga)
    assert saga.step == "AWAITING_STOCK_RELEASE" and session.types() == [stock.RELEASE_RESERVATION]

    # The stock is back: the order no longer waits for Payments.
    await released(session, saga)
    assert (order.status, saga.step, order.cancellation_reason) == ("CANCELLED", "CANCELLED", "authorization_timeout")
    assert session.types()[-1] == order_events.ORDER_CANCELLED

    # A late success is still voided automatically.
    late = message(pay.PAYMENT_AUTHORIZED, saga, operation_id=authorization_id, amount_minor=100)
    await apply_payment_result(session, late, saga)
    assert session.types()[-1] == pay.PAYMENT_VOID and saga.timed_out_authorization_id is None
    void_id = saga.late_authorization_void_id
    await apply_payment_void(session, message(pay.PAYMENT_VOIDED, saga, operation_id=void_id, amount_minor=100), saga)
    assert saga.late_authorization_void_id is None and order.status == "CANCELLED"

    # A duplicate callback of the same authorization changes nothing.
    count = len(session.added)
    await apply_payment_result(session, late, saga)
    assert len(session.added) == count


async def test_late_rejection_after_timeout_needs_no_void():
    order, saga = pending_order(100), saga_at("AWAITING_AUTHORIZATION")
    authorization_id = saga.expected_operation_id
    session = FakeSession(order)
    _start_authorization_timeout(session, saga)
    await released(session, saga)
    late = message(pay.PAYMENT_AUTHORIZATION_REJECTED, saga, operation_id=authorization_id,
                   amount_minor=100, reason="authorization_declined")
    await apply_payment_result(session, late, saga)
    assert pay.PAYMENT_VOID not in session.types() and saga.timed_out_authorization_id is None


async def test_success_received_after_the_deadline_is_compensated_even_before_the_timeout_job():
    deadline = datetime.now(UTC)
    order = pending_order(100)
    saga = saga_at("AWAITING_AUTHORIZATION", authorization_deadline_at=deadline)
    session = FakeSession(order)
    late = message(pay.PAYMENT_AUTHORIZED, saga, amount_minor=100, received_at=deadline + timedelta(seconds=1))
    await apply_payment_result(session, late, saga)
    assert saga.step == "AWAITING_STOCK_RELEASE"
    assert session.types() == [stock.RELEASE_RESERVATION, pay.PAYMENT_VOID]


async def test_capture_compensation_cancels_after_both_stock_and_money_are_back():
    order, saga = pending_order(100), saga_at("AWAITING_CAPTURE")
    session = FakeSession(order)
    await apply_payment_capture(
        session, message(pay.PAYMENT_CAPTURE_REJECTED, saga, amount_minor=100, reason="capture_declined"), saga,
    )
    refund_id = saga.capture_compensation_id
    await apply_stock_restore(session, message(stock.STOCK_RESTORED, saga), saga)
    assert saga.step == "AWAITING_CAPTURE_COMPENSATION" and order.status == "PENDING"
    await apply_capture_compensation(
        session, message(pay.PAYMENT_REFUNDED, saga, operation_id=refund_id, amount_minor=100), saga,
    )
    assert (order.status, order.cancellation_reason) == ("CANCELLED", "capture_declined")


@pytest.mark.parametrize("refund_first", [True, False])
async def test_rejected_refund_ends_in_manual_review_not_in_a_dead_end(refund_first):
    order, saga = pending_order(100), saga_at("AWAITING_CAPTURE")
    session = FakeSession(order)
    await apply_payment_capture(
        session, message(pay.PAYMENT_CAPTURE_REJECTED, saga, amount_minor=100, reason="capture_declined"), saga,
    )
    rejected = message(pay.PAYMENT_REFUND_REJECTED, saga, operation_id=saga.capture_compensation_id,
                       amount_minor=100, reason="amount_exceeds_captured_balance")
    restored = message(stock.STOCK_RESTORED, saga)
    for event, apply in ([(rejected, apply_capture_compensation), (restored, apply_stock_restore)]
                         if refund_first else
                         [(restored, apply_stock_restore), (rejected, apply_capture_compensation)]):
        await apply(session, event, saga)
    assert saga.step == "CAPTURE_REFUND_REJECTED" and order.status == "PENDING"
    assert order_events.ORDER_CANCELLED not in session.types()


def test_outstanding_is_captured_minus_successful_refunds():
    operations = [
        {"kind": "AUTHORIZE", "status": "SUCCEEDED", "amount_minor": 1000},
        {"kind": "CAPTURE", "status": "SUCCEEDED", "amount_minor": 1000},
        {"kind": "REFUND", "status": "SUCCEEDED", "amount_minor": 400},
        {"kind": "REFUND", "status": "FAILED", "amount_minor": 600},
    ]
    assert outstanding_minor(operations) == 600
    assert outstanding_minor(operations + [{"kind": "REFUND", "status": "SUCCEEDED", "amount_minor": 600}]) == 0
