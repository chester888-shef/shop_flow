import asyncio
import json
import os
import sys
from uuid import uuid4

import asyncpg
from aio_pika import Message, connect


async def eventually(check):
    async with asyncio.timeout(30):
        while not (result := await check()):
            await asyncio.sleep(0.1)
    return result


async def main(service: str, order_id: int) -> None:
    database = await asyncpg.connect(os.environ[f"{service.upper()}_DATABASE_URL"].replace("+asyncpg", ""))
    amqp_url = os.environ[f"{service.upper()}_AMQP_URL"]
    try:
        message_id = uuid4()
        sequence = 1
        if service == "catalog":
            await database.execute("""
                INSERT INTO products (id, name, price_minor) VALUES (901, 'DLQ fixture', 1250);
                INSERT INTO stock (product_id, warehouse_id, on_hand) VALUES (901, 1, 6);
            """)
            message_type = "catalog.reserve_stock.v1"
            payload = {"latitude": 0, "longitude": 0, "items": [{"product_id": 901, "quantity": 2}]}
            table = "outbox"
            condition = f"order_id <> {order_id} OR message_type <> 'stock.reserved.v2'"
            effect_sql = "SELECT reserved FROM stock WHERE product_id=901"
            expected = 2
        elif service == "payments":
            await database.execute(
                "INSERT INTO paymentoperation (operation_id, order_id, amount_minor, kind, status) "
                "VALUES ($1, $2, 1250, 'AUTHORIZE', 'SUCCEEDED')", uuid4(), order_id,
            )
            await database.execute(
                "INSERT INTO inbox (message_id, order_id, message_type, sequence, payload, processed_at) "
                "VALUES ($1, $2, 'payments.authorize.v1', 1, '{}', now())", uuid4(), order_id,
            )
            message_type = "payments.capture.v1"
            payload = {"operation_id": str(message_id), "amount_minor": 1250}
            sequence = 2
            table = "outbox"
            condition = f"order_id <> {order_id} OR message_type <> 'payment.captured.v1'"
            effect_sql = f"SELECT count(*) FROM paymentoperation WHERE order_id={order_id} AND kind='CAPTURE'"
            expected = 1
        elif service == "notifications":
            message_type = "order.confirmed.v1"
            payload = {"user_id": 1, "total_minor": 1250}
            table = "notifications"
            condition = f"order_id <> {order_id}"
            effect_sql = f"SELECT count(*) FROM notifications WHERE order_id={order_id} AND status='SENT'"
            expected = 1
        else:
            raise ValueError(f"Unsupported service: {service}")

        payload["order_id"] = order_id
        original = {
            "message_id": str(message_id), "order_id": order_id, "message_type": message_type,
            "sequence": sequence, "payload": payload,
        }
        async with database.transaction():
            await database.execute(f"ALTER TABLE {table} ADD CONSTRAINT smoke_retry_failure CHECK ({condition}) NOT VALID")
            await database.execute(
                "INSERT INTO inbox (message_id, order_id, message_type, sequence, payload) "
                "VALUES ($1, $2, $3, $4, $5)", message_id, order_id, message_type, sequence, json.dumps(payload),
            )

        await eventually(lambda: database.fetchval(
            "SELECT published_at FROM outbox WHERE order_id=$1 AND message_type=$2",
            order_id, f"{service}.inbox.dead_lettered.v1",
        ))
        async with await connect(amqp_url, timeout=5) as broker:
            channel = await broker.channel()
            dlq = await channel.declare_queue(f"{service}.dlq", durable=True)
            dead_letter = await dlq.get(timeout=5)
            async with dead_letter.process():
                result = json.loads(dead_letter.body)["payload"]
                assert result["original"] == original and result["failed_attempts"] == 5
        assert await database.fetchval(effect_sql) == 0
        await database.execute(f"ALTER TABLE {table} DROP CONSTRAINT smoke_retry_failure")
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "app.dlq", "replay", str(message_id), stdout=asyncio.subprocess.PIPE,
        )
        output, _ = await process.communicate()
        assert process.returncode == 0, output.decode()
        await eventually(lambda: database.fetchval(
            "SELECT processed_at FROM inbox WHERE message_id=$1", message_id,
        ))

        async with await connect(amqp_url, timeout=5) as redelivery:
            publisher = await redelivery.channel(publisher_confirms=True, on_return_raises=True)
            # Service users may not use the default exchange; this is the service's own entry.
            exchange = await publisher.get_exchange(f"{service}.in", ensure=False)
            await exchange.publish(Message(json.dumps(original).encode()), routing_key="commands")
        await asyncio.sleep(0.75)
        assert await database.fetchval(effect_sql) == expected
        assert await database.fetchval(
            "SELECT count(*) FROM inbox WHERE message_id=$1", message_id,
        ) == 1
        assert await database.fetchval(
            "SELECT count(*) FROM outbox WHERE order_id=$1 AND message_type=$2",
            order_id, f"{service}.inbox.replay.v1",
        ) == 1
        print(f"PASS: {service} DLQ, replay, and a single business effect after redelivery")
    finally:
        await database.close()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], int(sys.argv[2])))
