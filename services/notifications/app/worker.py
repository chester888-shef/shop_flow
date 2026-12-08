import asyncio
import logging

from shopflow_common.telemetry import configure_tracing, message_log_context
from shopflow_common.worker import run_processors
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import session_factory
from app.inbox_retry import policy
from app.models import InboxMessage
from app.services import EVENTS, record_notification

logger = logging.getLogger(__name__)


async def process_pending_notification(session: AsyncSession) -> bool:
    async with session.begin():
        statement = (
            select(InboxMessage)
            .where(
                *policy.ready(),
                InboxMessage.message_type.in_(EVENTS),
                InboxMessage.sequence == 1,
            )
            .order_by(InboxMessage.received_at, InboxMessage.message_id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        message = (await session.scalars(statement)).one_or_none()
        if message is None:
            return False

        created = False
        schema, notification_type = EVENTS[message.message_type]
        async with policy.attempt(session, message):
            payload = schema.model_validate(message.payload)
            if payload.order_id != message.order_id:
                raise ValueError("Payload order_id must match the Inbox message")
            created = await record_notification(session, notification_type, payload)

    # Logged after commit: the database row is the record that the email was sent once.
    if created and message.processed_at is not None:
        with message_log_context(message.trace_headers):
            logger.info(
                "Email sent type=%s order_id=%s user_id=%s reason=%s",
                notification_type, payload.order_id, payload.user_id, getattr(payload, "reason", None),
            )
    return True


async def main() -> None:
    configure_tracing()
    logging.basicConfig(level=logging.INFO)
    await run_processors(session_factory(), [process_pending_notification], logger)


if __name__ == "__main__":
    asyncio.run(main())
