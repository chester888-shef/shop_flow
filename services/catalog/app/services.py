import math
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import InboxMessage, Reservation, ReservationItem, Stock, Warehouse
from app.schemas import RequestedItem


async def store_inbox_message(
    session: AsyncSession,
    envelope: dict,
) -> None:
    statement = (
        insert(InboxMessage)
        .values(
            message_id=UUID(str(envelope["message_id"])),
            order_id=envelope["order_id"],
            message_type=envelope["message_type"],
            sequence=envelope["sequence"],
            payload=envelope["payload"],
        )
        .on_conflict_do_nothing(index_elements=["message_id"])
    )

    async with session.begin():
        await session.execute(statement)


async def reserve_stock(
    session: AsyncSession,
    *,
    order_id: int,
    items: list[RequestedItem],
    latitude: float,
    longitude: float,
) -> list[ReservationItem] | None:
    """Stage a complete reservation within the caller's transaction."""
    if not items or any(item["quantity"] <= 0 for item in items):
        raise ValueError("Reservation requires at least one item with positive quantities")

    requested: Counter[int] = Counter()
    for item in items:
        requested[item["product_id"]] += item["quantity"]

    statement = (
        select(Stock, Warehouse)
        .join(Warehouse, Stock.warehouse_id == Warehouse.id)
        .where(Stock.product_id.in_(list(requested)))
        .order_by(Stock.product_id, Stock.warehouse_id)
        .with_for_update(of=Stock)
        .execution_options(populate_existing=True)
    )
    candidates: dict[int, list[tuple[Stock, float]]] = defaultdict(list)
    for stock, warehouse in await session.execute(statement):
        distance = _distance_km(latitude, longitude, warehouse)
        candidates[stock.product_id].append((stock, distance))

    allocation: list[tuple[Stock, int]] = []
    for product_id, quantity in requested.items():
        ranked = sorted(
            candidates[product_id],
            key=lambda pair: (
                pair[1],
                -(pair[0].on_hand - pair[0].reserved),
                pair[0].warehouse_id,
            ),
        )
        plan = plan_product_reservation([stock for stock, _ in ranked], quantity)
        if plan is None:
            return None
        allocation.extend(plan)

    session.add(
        Reservation(
            order_id=order_id,
            status="ACTIVE",
            expires_at=datetime.now(UTC) + timedelta(minutes=15),
        )
    )
    await session.flush()

    reservation_items = []
    for stock, quantity in allocation:
        stock.reserved += quantity
        reservation_items.append(
            ReservationItem(
                order_id=order_id,
                product_id=stock.product_id,
                warehouse_id=stock.warehouse_id,
                quantity=quantity,
            )
        )
    session.add_all(reservation_items)
    return reservation_items


def plan_product_reservation(
    stock_rows: list[Stock],
    quantity: int,
) -> list[tuple[Stock, int]] | None:
    remaining = quantity
    plan: list[tuple[Stock, int]] = []

    for stock in stock_rows:
        available = stock.on_hand - stock.reserved
        take = min(available, remaining)
        if take == 0:
            continue

        plan.append((stock, take))
        remaining -= take
        if remaining == 0:
            return plan

    return None


def _distance_km(latitude: float, longitude: float, warehouse: Warehouse) -> float:
    latitude_rad = math.radians(latitude)
    warehouse_latitude_rad = math.radians(warehouse.latitude)
    latitude_delta = warehouse_latitude_rad - latitude_rad
    longitude_delta = math.radians(warehouse.longitude - longitude)
    haversine = (
        math.sin(latitude_delta / 2) ** 2
        + math.cos(latitude_rad)
        * math.cos(warehouse_latitude_rad)
        * math.sin(longitude_delta / 2) ** 2
    )
    return 2 * 6371 * math.asin(math.sqrt(min(1.0, haversine)))
