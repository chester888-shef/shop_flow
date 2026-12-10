"""Operator command: finish an order whose compensating refund was rejected.

Usage: python -m app.resolve ORDER_ID

Payments rejects the automatic refund when part of the money was already returned by hand. The saga
then waits in CAPTURE_REFUND_REJECTED. After the operator refunds the rest, this command asks
Payments what was really captured and refunded, and only then cancels the order.
"""

import argparse
import asyncio
from datetime import UTC, datetime
from os import environ

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import session_factory
from app.models import Order, OrderSaga
from app.worker import _cancel

WAITING_STEP = "CAPTURE_REFUND_REJECTED"


class NotResolvable(Exception):
    """The order must stay as it is; the message tells the operator why."""


def outstanding_minor(operations: list[dict]) -> int:
    """Captured money that has not been refunded yet."""
    def total(kind: str) -> int:
        return sum(
            item["amount_minor"] for item in operations
            if item["kind"] == kind and item["status"] == "SUCCEEDED"
        )

    return total("CAPTURE") - total("REFUND")


async def close_after_manual_refund(session: AsyncSession, order_id: int, outstanding: int) -> None:
    async with session.begin():
        saga = await session.get(OrderSaga, order_id, with_for_update=True)
        if saga is None or saga.step != WAITING_STEP:
            raise NotResolvable(f"Order {order_id} is not waiting in {WAITING_STEP}")
        if outstanding > 0:
            raise NotResolvable(f"{outstanding} minor units are still not refunded")
        order = await session.get_one(Order, order_id)
        saga.history = [
            *saga.history,
            {"event": "manual.refund_confirmed", "step": "CANCELLED", "at": datetime.now(UTC).isoformat()},
        ]
        _cancel(session, order, saga)


async def payment_operations(order_id: int) -> list[dict]:
    async with httpx.AsyncClient(timeout=10, trust_env=False) as client:
        token = await client.post(
            f"{environ['IDENTITY_URL']}/auth/token",
            auth=("orders", environ["IDENTITY_ORDERS_CLIENT_SECRET"]),
            data={"grant_type": "client_credentials", "scope": "payments:read"},
        )
        token.raise_for_status()
        response = await client.get(
            f"{environ['PAYMENTS_URL']}/payments/{order_id}",
            headers={"Authorization": f"Bearer {token.json()['access_token']}"},
        )
        response.raise_for_status()
        return response.json()


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("order_id", type=int)
    order_id = parser.parse_args().order_id
    try:
        outstanding = outstanding_minor(await payment_operations(order_id))
        async with session_factory()() as session:
            await close_after_manual_refund(session, order_id, outstanding)
    except NotResolvable as error:
        print(f"Not changed: {error}")
        return 1
    print(f"Order {order_id} is CANCELLED")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
