import asyncio
import logging
from datetime import UTC, datetime
from uuid import uuid4

from pydantic import ValidationError
from shopflow_common.stock_events import (
    STOCK_REJECTED,
    STOCK_RESERVED,
    StockAllocation,
    StockRejectedPayload,
    StockReservedPayload,
)
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import session_factory
from app.models import InboxMessage, OutboxMessage, Product
from app.schemas import ReserveStockPayload
from app.services import reserve_stock

logger = logging.getLogger(__name__)


async def process_pending_reservation(session: AsyncSession) -> bool:
    async with session.begin():
        statement = (
            select(InboxMessage)
            .where(
                InboxMessage.processed_at.is_(None),
                InboxMessage.message_type == "catalog.reserve_stock.v1",
                InboxMessage.sequence == 1,
            )
            .order_by(InboxMessage.received_at, InboxMessage.message_id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        message = (await session.scalars(statement)).one_or_none()
        if message is None:
            return False

        result = await _reserve_and_build_result(session, message)
        session.add(
            OutboxMessage(
                message_id=uuid4(),
                order_id=message.order_id,
                destination="orders",
                message_type=(
                    STOCK_RESERVED
                    if isinstance(result, StockReservedPayload)
                    else STOCK_REJECTED
                ),
                sequence=1,
                payload=result.model_dump(mode="json"),
            )
        )
        message.processed_at = datetime.now(UTC)
    return True


async def _reserve_and_build_result(
    session: AsyncSession, message: InboxMessage
) -> StockReservedPayload | StockRejectedPayload:
    try:
        command = ReserveStockPayload.model_validate(message.payload)
    except ValidationError:
        command = None
    if command is None or command.order_id != message.order_id:
        return StockRejectedPayload(
            order_id=message.order_id,
            operation_id=message.message_id,
            reason="invalid_request",
        )

    items = await reserve_stock(
        session,
        order_id=message.order_id,
        items=command.items,
        latitude=command.latitude,
        longitude=command.longitude,
    )
    if items is None:
        return StockRejectedPayload(
            order_id=message.order_id,
            operation_id=message.message_id,
            reason="insufficient_stock",
        )
    
    product_ids = {item.product_id for item in items}
    statement = select(Product.id, Product.price_minor).where(
    Product.id.in_(product_ids))
    price_rows = await session.execute(statement)
    prices = {product_id: price for product_id, price in price_rows}

    return StockReservedPayload(
        order_id=message.order_id,
        operation_id=message.message_id,
        allocations=[
            StockAllocation(
                product_id=item.product_id,
                warehouse_id=item.warehouse_id,
                quantity=item.quantity,
                unit_price_minor=prices[item.product_id],
            )
            for item in items
        ],
    )


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    while True:
        try:
            async with session_factory()() as session:
                if await process_pending_reservation(session):
                    continue
        except SQLAlchemyError:
            logger.exception("Catalog reservation processing failed; will retry")
            await asyncio.sleep(1)
            continue
        await asyncio.sleep(0.25)


if __name__ == "__main__":
    asyncio.run(main())
