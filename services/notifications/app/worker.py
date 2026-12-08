import asyncio
import logging

from shopflow_common.order_events import ORDER_CONFIRMED, OrderConfirmedPayload
from shopflow_common.telemetry import configure_tracing, message_log_context
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import session_factory
from app.inbox_retry import policy
from app.models import InboxMessage
from app.services import record_order_confirmation

logger = logging.getLogger(__name__)


async def process_pending_notification(session: AsyncSession) -> bool:
    async with session.begin():
        statement = (
            select(InboxMessage)
            .where(
                *policy.ready(),
                InboxMessage.message_type == ORDER_CONFIRMED,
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
        async with policy.attempt(session, message):
            payload = OrderConfirmedPayload.model_validate(message.payload)
            if payload.order_id != message.order_id:
                raise ValueError("Payload order_id must match the Inbox message")
            created = await record_order_confirmation(session, payload)

    if created and message.processed_at is not None:
        with message_log_context(message.trace_headers):
            logger.info(
                "Confirmation email sent order_id=%s user_id=%s",
                payload.order_id,
                payload.user_id,
            )
    return True


async def main() -> None:
    configure_tracing()
    logging.basicConfig(level=logging.INFO)
    while True:
        try:
            async with session_factory()() as session:
                if await process_pending_notification(session):
                    continue
        except (SQLAlchemyError, ValueError):
            logger.exception("Notification processing failed; will retry")
            await asyncio.sleep(1)
            continue
        await asyncio.sleep(0.25)


if __name__ == "__main__":
    asyncio.run(main())
