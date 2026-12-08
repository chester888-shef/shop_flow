from typing import Annotated

from fastapi import APIRouter, Depends, Path
from pydantic import BaseModel
from shopflow_common.auth import require_scope
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.models import Product, ReservationItem

router = APIRouter(tags=["catalog"])


class CatalogOrderItem(BaseModel):
    product_id: int
    name: str
    quantity: int


@router.get(
    "/catalog/orders/{order_id}/items",
    dependencies=[Depends(require_scope("catalog:read", token_use="service"))],
)
async def order_items(
    order_id: Annotated[int, Path(gt=0, le=2**31 - 1)],
    session: Annotated[AsyncSession, Depends(get_session)],
) -> list[CatalogOrderItem]:
    statement = (
        select(Product.id, Product.name, func.sum(ReservationItem.quantity))
        .join(ReservationItem, ReservationItem.product_id == Product.id)
        .where(ReservationItem.order_id == order_id)
        .group_by(Product.id, Product.name)
        .order_by(Product.id)
    )
    return [
        CatalogOrderItem(product_id=product_id, name=name, quantity=quantity)
        for product_id, name, quantity in await session.execute(statement)
    ]
