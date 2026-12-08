import asyncio
import json
import os
import sys
from uuid import UUID, uuid4

import asyncpg
from aio_pika import connect


async def eventually(check):
    async with asyncio.timeout(25):
        while not (result := await check()):
            await asyncio.sleep(0.1)
    return result


async def cli(*args: str) -> str:
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "app.dlq", *args, stdout=asyncio.subprocess.PIPE,
    )
    stdout, _ = await process.communicate()
    assert process.returncode == 0, stdout.decode()
    return stdout.decode().strip()


async def main() -> None:
    database = await asyncpg.connect(os.environ["ORDERS_DATABASE_URL"].replace("+asyncpg", ""))
    amqp_url = os.environ["ORDERS_AMQP_URL"]
    try:
        async def seed_result(message_type: str, **payload) -> tuple[int, UUID]:
            order_id = await database.fetchval(
                "INSERT INTO orders (user_id, status) VALUES (1, 'PENDING') RETURNING id"
            )
            operation_id, message_id = uuid4(), uuid4()
            await database.execute(
                "INSERT INTO order_sagas (order_id, step, history, expected_operation_id) "
                "VALUES ($1, 'AWAITING_RESERVATION', '[]', $2)", order_id, operation_id,
            )
            await database.execute(
                "INSERT INTO inbox (message_id, order_id, message_type, sequence, payload) "
                "VALUES ($1, $2, $3, 1, $4)", message_id, order_id, message_type,
                json.dumps({"order_id": order_id, "operation_id": str(operation_id), **payload}),
            )
            return order_id, message_id

        async with database.transaction():
            order_id, failing = await seed_result("stock.reserved.v2", allocations=[{
                "product_id": 1, "warehouse_id": 1, "quantity": 1, "unit_price_minor": 1250,
            }])
            future = uuid4()
            await database.execute(
                "INSERT INTO inbox (message_id, order_id, message_type, sequence, payload) "
                "VALUES ($1, $2, 'stock.confirmed.v1', 2, $3)", future, order_id,
                json.dumps({"order_id": order_id, "operation_id": str(uuid4())}),
            )
            await database.execute(
                "ALTER TABLE outbox ADD CONSTRAINT dlq_smoke_failure "
                f"CHECK (order_id <> {order_id} OR message_type <> 'payments.authorize.v1') NOT VALID"
            )
            healthy_order, _ = await seed_result("stock.rejected.v1", reason="insufficient_stock")

        async def read_failure():
            row = await database.fetchrow("SELECT * FROM inbox WHERE message_id=$1", failing)
            return row if row["failed_attempts"] else None

        first = await eventually(read_failure)
        assert first["failed_attempts"] == 1 and first["next_attempt_at"] is not None
        assert first["processed_at"] is None
        assert await database.fetchval("SELECT total_minor FROM orders WHERE id=$1", order_id) is None
        assert await database.fetchval("SELECT count(*) FROM order_items WHERE order_id=$1", order_id) == 0
        await eventually(lambda: database.fetchval(
            "SELECT status='CANCELLED' FROM orders WHERE id=$1", healthy_order,
        ))
        await eventually(lambda: database.fetchval(
            "SELECT published_at FROM outbox WHERE order_id=$1 "
            "AND message_type='orders.inbox.dead_lettered.v1'", order_id,
        ))
        async with await connect(amqp_url, timeout=5) as broker:
            channel = await broker.channel()
            queue = await channel.declare_queue("orders.dlq", durable=True)
            delivery = await queue.get(timeout=5)
            async with delivery.process():
                dead_letter = json.loads(delivery.body)["payload"]
                assert dead_letter["failed_attempts"] == 5
                assert dead_letter["original"]["message_id"] == str(failing)
                assert "23514" in dead_letter["error"]
        assert await database.fetchval("SELECT processed_at FROM inbox WHERE message_id=$1", future) is None
        listed = [json.loads(line) for line in (await cli("list")).splitlines()]
        assert any(row["message_id"] == str(failing) and row["failed_attempts"] == 5 for row in listed)

        await database.execute("ALTER TABLE outbox DROP CONSTRAINT dlq_smoke_failure")
        await cli("replay", str(failing))
        await eventually(lambda: database.fetchval(
            "SELECT processed_at FROM inbox WHERE message_id=$1", failing,
        ))
        assert await database.fetchval("SELECT total_minor FROM orders WHERE id=$1", order_id) == 1250
        assert await database.fetchval("SELECT count(*) FROM order_items WHERE order_id=$1", order_id) == 1
        assert await database.fetchval(
            "SELECT count(*) FROM outbox WHERE order_id=$1 AND message_type='payments.authorize.v1'", order_id,
        ) == 1
        assert not any(row["message_id"] == str(failing) for row in [
            json.loads(line) for line in (await cli("list")).splitlines()
        ])
        print("PASS: backoff, savepoint rollback, five attempts, RabbitMQ DLQ, stream ordering and replay")
    finally:
        await database.close()


if __name__ == "__main__":
    asyncio.run(main())
