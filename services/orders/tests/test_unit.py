"""Saga transition table, without a broker or a database."""

from types import SimpleNamespace
from uuid import uuid4

import pytest
from pydantic import ValidationError
from shopflow_common import payment_events as pay, stock_events as stock

from app.models import Order, OrderSaga
from app.schemas import OrderCreate
from app.worker import apply_payment_capture, apply_payment_result, apply_stock_result


class FakeSession:
    def __init__(self, order):
        self.order, self.added = order, []

    async def get_one(self, _model, _key):
        return self.order

    def add(self, item):
        self.added.append(item)

    def add_all(self, items):
        self.added.extend(items)


def saga_at(step, **fields):
    return OrderSaga(order_id=1, step=step, history=[{"step": step}], expected_operation_id=uuid4(), **fields)


def message(message_type, saga, **payload):
    payload = {"order_id": 1, "operation_id": str(saga.expected_operation_id), **payload}
    return SimpleNamespace(message_type=message_type, payload=payload, received_at=None)


def pending_order(total=None):
    return Order(id=1, user_id=1, status="PENDING", total_minor=total)


async def test_rejected_reservation_cancels_with_a_reason():
    order, saga = pending_order(), saga_at("AWAITING_RESERVATION")
    session = FakeSession(order)
    await apply_stock_result(session, message(stock.STOCK_REJECTED, saga, reason="insufficient_stock"), saga)
    assert (order.status, saga.step) == ("CANCELLED", "CANCELLED")
    assert saga.history[-1]["reason"] == "insufficient_stock" and session.added == []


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
