import asyncio
import logging
from functools import partial
from os import environ
from uuid import UUID, uuid5

from sqlalchemy import func, or_

from shopflow_common.relay import run_relay

from app.db import session_factory
from app.inbox_retry import policy
from app.models import OutboxMessage


def duplicate_callback_id(message_id: UUID, destination: str, *, percent: int) -> UUID | None:
    # The same outbox row must produce the same IDs after a publisher restart.
    if destination == "orders" and message_id.int % 100 < percent:
        return uuid5(message_id, "payment-callback-duplicate")
    return None


# Every destination of this Outbox, including its own replay requests.
QUEUES = ("orders.commands", "payments.commands")


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    percent = int(environ.get("PAYMENTS_DUPLICATE_CALLBACK_PERCENT", "0"))
    if not 0 <= percent <= 100:
        raise ValueError("PAYMENTS_DUPLICATE_CALLBACK_PERCENT must be between 0 and 100")
    await run_relay(
        environ["PAYMENTS_AMQP_URL"], session_factory(), OutboxMessage.__table__,
        eligible=or_(OutboxMessage.publish_after.is_(None), OutboxMessage.publish_after <= func.now()),
        duplicate_id=partial(duplicate_callback_id, percent=percent) if percent else None,
        declare_queues=(policy.dlq_queue, *QUEUES),
    )


if __name__ == "__main__":
    asyncio.run(main())
