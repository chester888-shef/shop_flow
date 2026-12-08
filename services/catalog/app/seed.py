"""Demo products and warehouses for a local run. Safe to repeat: existing rows are kept."""

import asyncio

from sqlalchemy.dialects.postgresql import insert

from app.db import session_factory
from app.models import Product, Stock, Warehouse

PRODUCTS = [
    {"id": 1, "name": "Keyboard", "price_minor": 250000},
    {"id": 2, "name": "Mouse", "price_minor": 90000},
]
WAREHOUSES = [
    {"id": 1, "latitude": 50.45, "longitude": 30.52},  # Kyiv
    {"id": 2, "latitude": 49.84, "longitude": 24.03},  # Lviv
]
STOCK = [
    {"product_id": product["id"], "warehouse_id": warehouse["id"], "on_hand": 100}
    for product in PRODUCTS
    for warehouse in WAREHOUSES
]


async def main() -> None:
    async with session_factory().begin() as session:
        for model, rows in ((Product, PRODUCTS), (Warehouse, WAREHOUSES), (Stock, STOCK)):
            await session.execute(insert(model).values(rows).on_conflict_do_nothing())
    print("Catalog demo data is ready: products 1 and 2, warehouses 1 and 2")


if __name__ == "__main__":
    asyncio.run(main())
