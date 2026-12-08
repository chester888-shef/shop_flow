import asyncio
import logging
from os import environ

from shopflow_common.relay import run_relay

from app.db import session_factory
from app.inbox_retry import policy
from app.inbox_retry import policy
from app.models import OutboxMessage


# Every destination of this Outbox, including its own replay requests.
QUEUES = ("notifications.commands",)


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    await run_relay(
        environ["NOTIFICATIONS_AMQP_URL"], session_factory(), OutboxMessage.__table__,
        declare_queues=(policy.dlq_queue, *QUEUES),
    )


if __name__ == "__main__":
    asyncio.run(main())
