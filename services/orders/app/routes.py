from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Path
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import get_current_user_id, get_reading_user_id
from app.db import get_session
from app.models import Order, OrderSaga
from app.schemas import OrderAccepted, OrderCreate, OrderDetails
from app.services import create_order

router = APIRouter(prefix="/orders", tags=["orders"])


@router.post("", status_code=202, response_model=OrderAccepted)
async def post_order(
    body: OrderCreate,
    idempotency_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=255)
    ],
    user_id: Annotated[int, Depends(get_current_user_id)],
    session: Annotated[AsyncSession, Depends(get_session)],
) -> OrderAccepted:
    return await create_order(session, user_id, idempotency_key, body)


@router.get("/{order_id}")
async def get_order(
    order_id: Annotated[int, Path(gt=0, le=2**31 - 1)],
    user_id: Annotated[int, Depends(get_reading_user_id)],
    session: Annotated[AsyncSession, Depends(get_session)],
) -> OrderDetails:
    statement = (
        select(Order, OrderSaga.history)
        .join(OrderSaga, OrderSaga.order_id == Order.id)
        .where(Order.id == order_id, Order.user_id == user_id)
    )
    result = (await session.execute(statement)).one_or_none()
    if result is None:
        raise HTTPException(404, "Order not found")
    order, history = result
    return OrderDetails(
        order_id=order.id, status=order.status, total_minor=order.total_minor,
        cancellation_reason=order.cancellation_reason, created_at=order.created_at, history=history,
    )
