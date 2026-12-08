import asyncio
import logging
from collections import Counter
from datetime import UTC, datetime
from uuid import uuid4

from shopflow_common.stock_events import (
    STOCK_REJECTED,
    STOCK_RESERVED,
    StockRejectedPayload,
    StockReservedPayload,
)
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import session_factory
from app.models import InboxMessage, Order, OrderItem, OrderSaga, OutboxMessage

logger = logging.getLogger(__name__)

STOCK_RESULT_TYPES = (STOCK_RESERVED, STOCK_REJECTED)


async def process_pending_stock_result(session: AsyncSession) -> bool:
    async with session.begin():
        inbox_query = (
            select(InboxMessage)
            .where(
                InboxMessage.processed_at.is_(None),
                InboxMessage.message_type.in_(STOCK_RESULT_TYPES),
                InboxMessage.sequence == 1,
            )
            .order_by(InboxMessage.received_at, InboxMessage.message_id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        message = (await session.scalars(inbox_query)).one_or_none()
        if message is None:
            return False

        saga_query = (
            select(OrderSaga)
            .where(OrderSaga.order_id == message.order_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        saga = (await session.scalars(saga_query)).one()

        await apply_stock_result(session, message, saga)
        message.processed_at = datetime.now(UTC)
    return True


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
        order.status = "CANCELLED"
        saga.step = "CANCELLED"
        saga.expected_operation_id = None
        entry["reason"] = result.reason
    else:
        _queue_authorization(session, order, saga, result)

    saga.history = [*saga.history, {**entry, "step": saga.step}]


def _queue_authorization(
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
    session.add(
        OutboxMessage(
            message_id=operation_id,
            order_id=order.id,
            destination="payments",
            message_type="payments.authorize.v1",
            sequence=1,
            payload={
                "order_id": order.id,
                "operation_id": str(operation_id),
                "amount_minor": total_minor,
            },
        )
    )


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    while True:
        try:
            async with session_factory()() as session:
                if await process_pending_stock_result(session):
                    continue
        except (SQLAlchemyError, ValueError):
            logger.exception("Orders stock result processing failed; will retry")
            await asyncio.sleep(1)
            continue
        await asyncio.sleep(0.25)


if __name__ == "__main__":
    asyncio.run(main())
