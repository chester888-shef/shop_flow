import asyncio
import logging
from os import environ

import aio_pika
from fastapi import FastAPI
from fastapi.responses import JSONResponse, Response
from sqlalchemy import text

from shopflow_common.messaging import rejected_queue

logger = logging.getLogger(__name__)


async def _check_database(factory):
    async with factory()() as session:
        await session.execute(text("SELECT 1"))


async def _check_broker(variable):
    connection = await aio_pika.connect(environ[variable], timeout=2)
    await connection.close()


def install_health(app: FastAPI, factory, *, broker_env: str | None = None):
    @app.get("/health/live")
    async def live():
        return {"status": "ok"}

    @app.get("/health/ready")
    async def ready():
        checks = {"database": _check_database(factory)}
        if broker_env:
            checks["broker"] = _check_broker(broker_env)
        results = await asyncio.gather(
            *(asyncio.wait_for(check, 2) for check in checks.values()),
            return_exceptions=True,
        )
        failed = [name for name, result in zip(checks, results) if isinstance(result, Exception)]
        if failed:
            return JSONResponse({"status": "unavailable", "failed": failed}, status_code=503)
        return {"status": "ready"}


async def _rejected_count(broker_env: str) -> int:
    service = broker_env.removesuffix("_AMQP_URL").lower()
    connection = await aio_pika.connect(environ[broker_env], timeout=2)
    async with connection:
        channel = await connection.channel()
        queue = await channel.declare_queue(rejected_queue(service), durable=True)
        return queue.declaration_result.message_count


def install_metrics(app: FastAPI, factory, *, broker_env: str, saga_metrics=None):
    @app.get("/metrics", include_in_schema=False)
    async def metrics():
        async with factory()() as session:
            backlog, dead = (await session.execute(text("""
                SELECT (SELECT count(*) FROM outbox WHERE published_at IS NULL),
                       (SELECT count(*) FROM inbox
                        WHERE dead_lettered_at IS NOT NULL AND processed_at IS NULL)
            """))).one()
            lines = [
                "# TYPE shopflow_outbox_backlog gauge", f"shopflow_outbox_backlog {backlog}",
                "# TYPE shopflow_dlq_unresolved gauge", f"shopflow_dlq_unresolved {dead}",
            ]
            if saga_metrics:
                lines.extend(await saga_metrics(session))
        # The gauge is left out during a broker outage so database metrics stay visible.
        try:
            rejected = await asyncio.wait_for(_rejected_count(broker_env), 2)
            lines += ["# TYPE shopflow_broker_rejected gauge", f"shopflow_broker_rejected {rejected}"]
        except Exception:
            logger.warning("Rejected queue size is unavailable", exc_info=True)
        return Response("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")
