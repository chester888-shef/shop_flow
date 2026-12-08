"""Run with the Catalog worker stopped, in the disposable smoke database."""
import asyncio

from sqlalchemy import text

from app.db import session_factory
from app.services import confirm_reservation, expire_one_reservation, release_reservation


async def main():
    factory = session_factory()
    async with factory.begin() as session:
        await session.execute(text("INSERT INTO products VALUES (98001, 'Expiry fixture', 10)"))
        await session.execute(text("""
            INSERT INTO stock(product_id, warehouse_id, on_hand, reserved)
            VALUES (98001, 1, 10, 3)
        """))
        await session.execute(text("""
            INSERT INTO reservation(order_id, status, expires_at) VALUES
                (98001, 'ACTIVE', now() - interval '2 minutes'),
                (98002, 'ACTIVE', now() - interval '1 minute'),
                (98003, 'ACTIVE', now() + interval '15 minutes')
        """))
        await session.execute(text("""
            INSERT INTO reservation_items(order_id, product_id, warehouse_id, quantity)
            SELECT id, 98001, 1, 1 FROM generate_series(98001,98003) AS id
        """))

    async with factory.begin() as confirming, factory() as scanner:
        assert not await confirm_reservation(confirming, order_id=98001)
        # confirm still owns the oldest row. Expiry must progress on the second row.
        assert await asyncio.wait_for(expire_one_reservation(scanner), timeout=3)
        assert not await expire_one_reservation(scanner)
    async with factory() as scanner:
        assert await expire_one_reservation(scanner)
        assert not await expire_one_reservation(scanner)
    async with factory.begin() as session:
        assert not await confirm_reservation(session, order_id=98002)
        assert await release_reservation(session, order_id=98002)
        assert await confirm_reservation(session, order_id=98003)
        assert (await session.execute(text(
            "SELECT on_hand, reserved FROM stock WHERE product_id=98001"
        ))).one() == (9, 0)
        # Leave one overdue reservation for the live worker to recover after restart.
        await session.execute(text("""
            UPDATE stock SET reserved=1 WHERE product_id=98001
        """))
        await session.execute(text("""
            INSERT INTO reservation VALUES (98004, 'ACTIVE', now() - interval '1 second')
        """))
        await session.execute(text("INSERT INTO reservation_items VALUES (98004, 98001, 1, 1)"))
    print("PASS: concurrent confirm, expired reservations, repeat release and valid confirm")


asyncio.run(main())
