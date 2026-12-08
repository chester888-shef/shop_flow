import asyncio
import logging
from typing import Literal
from uuid import uuid4

from pydantic import ValidationError
from shopflow_common.commands import RESERVE_STOCK
from shopflow_common.stock_events import (
    CONFIRM_RESERVATION,
    RELEASE_RESERVATION,
    RESTORE_RESERVATION,
    STOCK_CONFIRMATION_REJECTED,
    STOCK_CONFIRMED,
    STOCK_REJECTED,
    STOCK_RELEASE_REJECTED,
    STOCK_RELEASED,
    STOCK_RESERVED,
    STOCK_RESTORE_REJECTED,
    STOCK_RESTORED,
    ConfirmReservationPayload,
    ReleaseReservationPayload,
    RestoreReservationPayload,
    StockAllocation,
    StockConfirmationRejectedPayload,
    StockConfirmedPayload,
    StockRejectedPayload,
    StockReleaseRejectedPayload,
    StockReleasedPayload,
    StockReservedPayload,
    StockRestoreRejectedPayload,
    StockRestoredPayload,
)
from shopflow_common.telemetry import configure_tracing
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.db import session_factory
from app.inbox_retry import policy
from app.models import InboxMessage, OutboxMessage, Product
from app.schemas import ReserveStockPayload
from app.services import (
    confirm_reservation,
    expire_one_reservation,
    release_reservation,
    reserve_stock,
    restore_reservation,
)

logger = logging.getLogger(__name__)


async def _load_pending_command(
    session: AsyncSession,
    *,
    message_type: str,
    sequence: int,
    predecessor_type: str | None = None,
) -> InboxMessage | None:
    statement = (
        select(InboxMessage)
        .where(
            *policy.ready(),
            InboxMessage.message_type == message_type,
            InboxMessage.sequence == sequence,
        )
        .order_by(InboxMessage.received_at, InboxMessage.message_id)
        .limit(1)
        .with_for_update(skip_locked=True)
    )
    if predecessor_type is not None:
        previous = aliased(InboxMessage)
        statement = statement.where(
            select(previous.message_id)
            .where(
                previous.order_id == InboxMessage.order_id,
                previous.message_type == predecessor_type,
                previous.sequence == sequence - 1,
                previous.processed_at.is_not(None),
            )
            .exists(),
            ~policy.earlier_failure(stream="catalog"),
        )
    return (await session.scalars(statement)).one_or_none()


async def process_pending_reservation(session: AsyncSession) -> bool:
    async with session.begin():
        message = await _load_pending_command(
            session, message_type=RESERVE_STOCK, sequence=1
        )
        if message is None:
            return False

        async with policy.attempt(session, message):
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


async def process_pending_confirm_command(session: AsyncSession) -> bool:
    async with session.begin():
        message = await _load_pending_command(
            session,
            message_type=CONFIRM_RESERVATION,
            sequence=2,
            predecessor_type=RESERVE_STOCK,
        )
        if message is None:
            return False

        async with policy.attempt(session, message):
            command = ConfirmReservationPayload.model_validate(message.payload)
            if command.order_id != message.order_id:
                raise ValueError("Payload order_id must match the Inbox message")

            confirmed = await confirm_reservation(session, order_id=command.order_id)
            result: StockConfirmedPayload | StockConfirmationRejectedPayload
            if confirmed:
                message_type = STOCK_CONFIRMED
                result = StockConfirmedPayload(
                    order_id=command.order_id, operation_id=command.operation_id
                )
            else:
                message_type = STOCK_CONFIRMATION_REJECTED
                result = StockConfirmationRejectedPayload(
                    order_id=command.order_id,
                    operation_id=command.operation_id,
                    reason="reservation_unavailable",
                )
            await _store_reservation_result(session, message_type, message.sequence, result)
    return True


async def process_pending_release_command(
    session: AsyncSession, *, sequence: Literal[2, 3] = 3
) -> bool:
    async with session.begin():
        message = await _load_pending_command(
            session,
            message_type=RELEASE_RESERVATION,
            sequence=sequence,
            predecessor_type=RESERVE_STOCK if sequence == 2 else CONFIRM_RESERVATION,
        )
        if message is None:
            return False

        async with policy.attempt(session, message):
            command = ReleaseReservationPayload.model_validate(message.payload)
            if command.order_id != message.order_id:
                raise ValueError("Payload order_id must match the Inbox message")

            released = await release_reservation(session, order_id=command.order_id)
            result: StockReleasedPayload | StockReleaseRejectedPayload
            if released:
                message_type = STOCK_RELEASED
                result = StockReleasedPayload(
                    order_id=command.order_id, operation_id=command.operation_id
                )
            else:
                message_type = STOCK_RELEASE_REJECTED
                result = StockReleaseRejectedPayload(
                    order_id=command.order_id,
                    operation_id=command.operation_id,
                    reason="reservation_unavailable",
                )
            await _store_reservation_result(session, message_type, message.sequence, result)
    return True


async def process_pending_restore_command(session: AsyncSession) -> bool:
    async with session.begin():
        message = await _load_pending_command(
            session,
            message_type=RESTORE_RESERVATION,
            sequence=3,
            predecessor_type=CONFIRM_RESERVATION,
        )
        if message is None:
            return False

        async with policy.attempt(session, message):
            command = RestoreReservationPayload.model_validate(message.payload)
            if command.order_id != message.order_id:
                raise ValueError("Payload order_id must match the Inbox message")

            restored = await restore_reservation(session, order_id=command.order_id)
            result: StockRestoredPayload | StockRestoreRejectedPayload
            if restored:
                message_type = STOCK_RESTORED
                result = StockRestoredPayload(
                    order_id=command.order_id, operation_id=command.operation_id
                )
            else:
                message_type = STOCK_RESTORE_REJECTED
                result = StockRestoreRejectedPayload(
                    order_id=command.order_id,
                    operation_id=command.operation_id,
                    reason="reservation_unavailable",
                )
            await _store_reservation_result(session, message_type, message.sequence, result)
    return True


async def _store_reservation_result(
    session: AsyncSession,
    message_type: str,
    sequence: int,
    result: (
        StockConfirmedPayload
        | StockConfirmationRejectedPayload
        | StockReleasedPayload
        | StockReleaseRejectedPayload
        | StockRestoredPayload
        | StockRestoreRejectedPayload
    ),
) -> None:
    statement = (
        insert(OutboxMessage)
        .values(
            message_id=uuid4(),
            order_id=result.order_id,
            destination="orders",
            message_type=message_type,
            sequence=sequence,
            payload=result.model_dump(mode="json"),
        )
        .on_conflict_do_nothing(
            index_elements=["destination", "order_id", "sequence"],
            index_where=text("destination = 'orders'"),
        )
        .returning(OutboxMessage.message_id)
    )
    if (await session.scalars(statement)).one_or_none() is None:
        previous_result = await session.scalar(
            select(OutboxMessage).where(
                OutboxMessage.destination == "orders",
                OutboxMessage.order_id == result.order_id,
                OutboxMessage.sequence == sequence,
            )
        )
        if (
            previous_result is None
            or previous_result.payload.get("operation_id") != str(result.operation_id)
        ):
            raise ValueError("Catalog result sequence was reused with another operation ID")


async def main() -> None:
    configure_tracing()
    logging.basicConfig(level=logging.INFO)
    while True:
        try:
            async with session_factory()() as session:
                reserved = await process_pending_reservation(session)
                confirmed = await process_pending_confirm_command(session)
                released_after_reservation = await process_pending_release_command(
                    session, sequence=2
                )
                released = await process_pending_release_command(session)
                restored = await process_pending_restore_command(session)
                expired = await expire_one_reservation(session)
                if (
                    expired or reserved or confirmed or released_after_reservation or released or restored
                ):
                    continue
        except (SQLAlchemyError, ValueError):
            logger.exception("Catalog reservation processing failed; will retry")
            await asyncio.sleep(1)
            continue
        await asyncio.sleep(0.25)


if __name__ == "__main__":
    asyncio.run(main())
