import asyncio
from datetime import timedelta

import pytest
from sqlalchemy import func, select

from app.models import Product, Reservation, Stock, Warehouse
from app.services import confirm_reservation, expire_one_reservation, reserve_stock
from service_db import truncate

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
async def clean(sessions):
    await truncate(sessions, "reservation_items", "reservation", "stock", "products", "warehouses")


async def seed(sessions, *stocks: tuple[int, int, int], warehouses=((1, 0, 0), (2, 10, 10))):
    async with sessions.begin() as session:
        session.add_all([Warehouse(id=i, latitude=lat, longitude=lon) for i, lat, lon in warehouses])
        session.add_all([Product(id=i, name=f"p{i}", price_minor=100) for i in {s[0] for s in stocks}])
        await session.flush()
        session.add_all([Stock(product_id=p, warehouse_id=w, on_hand=n) for p, w, n in stocks])


async def reserve(sessions, order_id, *items, at=(0, 0)):
    async with sessions.begin() as session:
        rows = await reserve_stock(
            session, order_id=order_id, latitude=at[0], longitude=at[1],
            items=[{"product_id": p, "quantity": q} for p, q in items],
        )
        return None if rows is None else [(r.warehouse_id, r.quantity) for r in rows]


async def test_200_parallel_orders_sell_exactly_50_units(sessions):
    await seed(sessions, (1, 1, 30), (1, 2, 20))
    limit = asyncio.Semaphore(40)  # stay below PostgreSQL max_connections

    async def order(order_id):
        async with limit:
            if await reserve(sessions, order_id, (1, 1)) is None:
                return False
            async with sessions.begin() as session:
                return await confirm_reservation(session, order_id=order_id)

    results = await asyncio.gather(*(order(i) for i in range(1, 201)))
    async with sessions() as session:
        rows = (await session.scalars(select(Stock))).all()
    assert sum(results) == 50
    assert [(row.on_hand, row.reserved) for row in rows] == [(0, 0), (0, 0)]


async def test_nearest_warehouse_first_then_split(sessions):
    await seed(sessions, (1, 1, 2), (1, 2, 10))
    assert await reserve(sessions, 1, (1, 5), at=(0, 0)) == [(1, 2), (2, 3)]


async def test_one_missing_item_reserves_nothing(sessions):
    await seed(sessions, (1, 1, 5), (2, 1, 1))
    assert await reserve(sessions, 1, (1, 2), (2, 2)) is None
    async with sessions() as session:
        assert [row.reserved for row in await session.scalars(select(Stock))] == [0, 0]
        assert await session.get(Reservation, 1) is None


async def test_overdue_reservation_is_released_and_cannot_be_confirmed(sessions):
    await seed(sessions, (1, 1, 5))
    await reserve(sessions, 1, (1, 2))
    async with sessions.begin() as session:
        reservation = await session.get_one(Reservation, 1)
        # Expiry is measured by the database clock, which may differ from this machine's.
        database_now = await session.scalar(select(func.now()))
        assert timedelta(minutes=14) < reservation.expires_at - database_now <= timedelta(minutes=15)
        reservation.expires_at = database_now - timedelta(seconds=1)

    async def confirm():
        async with sessions.begin() as session:
            return await confirm_reservation(session, order_id=1)

    async def expire():
        async with sessions() as session:
            return await expire_one_reservation(session)

    confirmed, _ = await asyncio.gather(confirm(), expire())
    assert confirmed is False
    async with sessions() as session:
        await expire_one_reservation(session)
    async with sessions() as session:
        row = (await session.scalars(select(Stock))).one()
        assert (row.on_hand, row.reserved) == (5, 0)


async def test_public_catalog_shows_prices_and_free_stock(sessions):
    import httpx

    from app.db import get_session
    from app.main import app

    await seed(sessions, (1, 1, 5), (1, 2, 3), (2, 1, 1))
    await reserve(sessions, 1, (1, 2))

    async def session_override():
        async with sessions() as session:
            yield session

    app.dependency_overrides[get_session] = session_override
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://catalog") as client:
            listed = (await client.get("/catalog/products")).json()
            one = await client.get("/catalog/products/1")
            missing = await client.get("/catalog/products/99")
            page = (await client.get("/catalog/products", params={"after_id": 1})).json()
    finally:
        app.dependency_overrides.clear()
    assert [(p["id"], p["price_minor"], p["available"]) for p in listed] == [(1, 100, 6), (2, 100, 1)]
    assert one.json()["warehouses"] == [{"warehouse_id": 1, "available": 3}, {"warehouse_id": 2, "available": 3}]
    assert missing.status_code == 404 and [p["id"] for p in page] == [2]
