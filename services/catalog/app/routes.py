from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Query
from pydantic import BaseModel
from shopflow_common.auth import require_scope
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.models import Product, ReservationItem, Stock

router = APIRouter(tags=["catalog"])
ProductId = Annotated[int, Path(gt=0, le=2**31 - 1)]


class CatalogOrderItem(BaseModel):
    product_id: int
    name: str
    quantity: int


class WarehouseStock(BaseModel):
    warehouse_id: int
    available: int


class ProductView(BaseModel):
    id: int
    name: str
    price_minor: int
    available: int
    warehouses: list[WarehouseStock]


@router.get("/catalog/products")
async def list_products(
    session: Annotated[AsyncSession, Depends(get_session)],
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    after_id: Annotated[int, Query(ge=0)] = 0,
) -> list[ProductView]:
    """Public price list with free stock (on hand minus reserved) per warehouse."""
    ids = select(Product.id).where(Product.id > after_id).order_by(Product.id).limit(limit)
    return await _load_products(session, list(await session.scalars(ids)))


@router.get("/catalog/products/{product_id}")
async def get_product(
    product_id: ProductId, session: Annotated[AsyncSession, Depends(get_session)],
) -> ProductView:
    products = await _load_products(session, [product_id])
    if not products:
        raise HTTPException(404, "Product not found")
    return products[0]


async def _load_products(session: AsyncSession, ids: list[int]) -> list[ProductView]:
    if not ids:
        return []
    statement = (
        select(Product, Stock.warehouse_id, Stock.on_hand - Stock.reserved)
        .outerjoin(Stock, Stock.product_id == Product.id)
        .where(Product.id.in_(ids))
        .order_by(Product.id, Stock.warehouse_id)
    )
    views: dict[int, ProductView] = {}
    for product, warehouse_id, available in await session.execute(statement):
        view = views.setdefault(product.id, ProductView(
            id=product.id, name=product.name, price_minor=product.price_minor, available=0, warehouses=[],
        ))
        if warehouse_id is not None:
            view.warehouses.append(WarehouseStock(warehouse_id=warehouse_id, available=available))
            view.available += available
    return list(views.values())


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
