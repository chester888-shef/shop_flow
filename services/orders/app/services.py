import hashlib
import json
from uuid import uuid4

from shopflow_common.commands import RESERVE_STOCK, ReserveStockPayload
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Order, OrderIdempotency, OrderSaga, OutboxMessage
from app.schemas import OrderAccepted, OrderCreate


class IdempotencyConflict(Exception):
    """The key has already been used for a different request."""


async def create_order(
    session: AsyncSession, user_id: int, key: str, body: OrderCreate
) -> OrderAccepted:
    payload = body.model_dump(mode="json")
    canonical_body = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    request_hash = hashlib.sha256(canonical_body.encode()).hexdigest()

    async with session.begin():
        claim = (
            insert(OrderIdempotency)
            .values(user_id=user_id, key=key, request_hash=request_hash)
            .on_conflict_do_nothing(index_elements=["user_id", "key"])
            .returning(OrderIdempotency)
        )
        record = (await session.scalars(claim)).one_or_none()
        if record is None:
            existing = await session.get_one(OrderIdempotency, (user_id, key))
            if existing.request_hash != request_hash:
                raise IdempotencyConflict
            return OrderAccepted.model_validate(existing.response)

        order = Order(user_id=user_id, status="PENDING")
        session.add(order)
        await session.flush()

        step = "AWAITING_RESERVATION"
        operation_id = uuid4()
        session.add(
            OrderSaga(
                order_id=order.id,
                step=step,
                history=[{"step": step}],
                expected_operation_id=operation_id,
            )
        )
        session.add(
            OutboxMessage(
                message_id=operation_id,
                order_id=order.id,
                destination="catalog",
                message_type=RESERVE_STOCK,
                sequence=1,
                payload=ReserveStockPayload(order_id=order.id, **payload).model_dump(mode="json"),
            )
        )
        response = OrderAccepted(order_id=order.id)
        record.response = response.model_dump(mode="json")

    return response
