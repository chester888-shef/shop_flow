import argparse
import asyncio
import json
import logging
from collections.abc import AsyncIterator, Iterable
from os import environ
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from aio_pika import DeliveryMode, Message, connect
from pydantic import BaseModel, ValidationError
from opentelemetry.trace import SpanKind, StatusCode
from sqlalchemy import DateTime, String, func, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Mapped, aliased, mapped_column

from shopflow_common.messaging import COMMANDS, MessageEnvelope, inbox_exchange, rejected_queue
from shopflow_common.telemetry import current_trace_headers, message_span

MAX_ATTEMPTS = 5
# Dead letters that return money or stock are retried on their own at this interval.
MAX_REDRIVE_DELAY = timedelta(seconds=60)
logger = logging.getLogger(__name__)


class InboxFields:
    message_id: Mapped[UUID] = mapped_column(primary_key=True)
    order_id: Mapped[int]
    message_type: Mapped[str]
    sequence: Mapped[int]
    payload: Mapped[dict] = mapped_column(JSONB)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    failed_attempts: Mapped[int] = mapped_column(server_default="0")
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    dead_lettered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str | None] = mapped_column(String(500))
    replay_request_id: Mapped[UUID | None]
    trace_headers: Mapped[dict[str, str] | None] = mapped_column(
        JSONB(none_as_null=True), default=current_trace_headers,
    )


class OutboxFields:
    message_id: Mapped[UUID] = mapped_column(primary_key=True)
    order_id: Mapped[int]
    destination: Mapped[str]
    message_type: Mapped[str]
    sequence: Mapped[int]
    payload: Mapped[dict] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    trace_headers: Mapped[dict[str, str] | None] = mapped_column(
        JSONB(none_as_null=True), default=current_trace_headers,
    )


class ReplayPayload(BaseModel):
    order_id: int
    original: MessageEnvelope


def _original_message(message: InboxFields) -> dict:
    return MessageEnvelope(
        message_id=message.message_id,
        order_id=message.order_id,
        message_type=message.message_type,
        sequence=message.sequence,
        payload=message.payload,
    ).model_dump(mode="json")


def _error_summary(error: Exception) -> str:
    name = type(error).__name__
    if isinstance(error, ValidationError):
        fields = [".".join(map(str, detail["loc"])) for detail in error.errors(include_input=False)]
        return f"{name}: {', '.join(fields)}"[:500]
    if isinstance(error, DBAPIError):
        sqlstate = getattr(error.orig, "sqlstate", None)
        return f"{name}: SQLSTATE {sqlstate}" if sqlstate else name
    if type(error) is ValueError:
        return f"{name}: {error}"[:500]
    return name


class InboxPolicy:
    """Retry, dead-letter and replay rules for one service's Inbox.

    After MAX_ATTEMPTS a message is dead-lettered: it is listed by the DLQ CLI, counted
    in `shopflow_dlq_unresolved` and announced in `<service>.dlq`. Most dead letters wait
    for a manual replay. Types in `redrive_types` (compensations and results that trigger
    them) are also retried automatically every MAX_REDRIVE_DELAY, because a saga must
    never stop halfway through returning stock or money.
    """

    def __init__(
        self, service: str, inbox: type[InboxFields], outbox: type[OutboxFields],
        *, redrive_types: Iterable[str] = (),
    ) -> None:
        self.service = service
        self.inbox = inbox
        self.outbox = outbox
        self.redrive_types = frozenset(redrive_types)
        self.dlq_queue = f"{service}.dlq"
        self.dead_letter_type = f"{service}.inbox.dead_lettered.v1"
        self.replay_type = f"{service}.inbox.replay.v1"

    def ready(self):
        inbox = self.inbox
        not_dead = inbox.dead_lettered_at.is_(None)
        if self.redrive_types:
            not_dead = not_dead | inbox.message_type.in_(self.redrive_types)
        return (
            inbox.processed_at.is_(None),
            not_dead,
            inbox.next_attempt_at.is_(None) | (inbox.next_attempt_at <= func.now()),
        )

    def earlier_failure(self, *, stream: str):
        inbox = self.inbox
        earlier = aliased(inbox)
        return (
            select(earlier.message_id)
            .where(
                earlier.order_id == inbox.order_id,
                earlier.message_type.startswith(f"{stream}."),
                earlier.sequence < inbox.sequence,
                earlier.processed_at.is_(None),
                earlier.failed_attempts > 0,
            )
            .exists()
        )

    @asynccontextmanager
    async def attempt(self, session: AsyncSession, message: InboxFields) -> AsyncIterator[None]:
        with message_span(
            f"inbox.process {message.message_type}", message.trace_headers, kind=SpanKind.CONSUMER,
            attributes={"messaging.message.id": str(message.message_id), "shopflow.order_id": message.order_id},
        ) as span:
            try:
                async with session.begin_nested():
                    yield
                    message.processed_at = datetime.now(UTC)
                    message.next_attempt_at = None
            except Exception as error:
                span.set_status(StatusCode.ERROR, _error_summary(error))
                if isinstance(error, DBAPIError) and error.connection_invalidated:
                    raise
                await session.refresh(message)
                await self._record_failure(session, message, error)

    async def _record_failure(
        self, session: AsyncSession, message: InboxFields, error: Exception,
    ) -> None:
        now = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        attempt = message.failed_attempts + 1
        message.failed_attempts = attempt
        message.last_error = _error_summary(error)
        logger.warning(
            "Inbox processing failed service=%s order_id=%s message_id=%s attempt=%s error=%s",
            self.service, message.order_id, message.message_id, attempt, message.last_error,
        )
        backoff = min(timedelta(seconds=2 ** min(attempt - 1, 16)), MAX_REDRIVE_DELAY)
        if attempt < MAX_ATTEMPTS:
            message.next_attempt_at = now + backoff
            return

        redrive = message.message_type in self.redrive_types
        message.next_attempt_at = now + backoff if redrive else None
        if message.dead_lettered_at is not None:
            return  # An automatic redrive failed again; the dead letter is already announced.
        message.dead_lettered_at = now
        session.add(self.outbox(
            message_id=uuid4(), order_id=message.order_id, destination=self.dlq_queue,
            message_type=self.dead_letter_type, sequence=message.sequence,
            trace_headers=current_trace_headers(),
            payload={
                "order_id": message.order_id, "original": _original_message(message),
                "failed_attempts": attempt, "error": message.last_error, "at": now.isoformat(),
            },
        ))

    async def request_replay(self, session: AsyncSession, message_id: UUID) -> UUID | None:
        async with session.begin():
            message = await session.get(self.inbox, message_id, with_for_update=True)
            if message is None or message.dead_lettered_at is None or message.processed_at is not None:
                return None
            if message.replay_request_id is not None:
                return message.replay_request_id

            replay_id = uuid4()
            message.replay_request_id = replay_id
            session.add(self.outbox(
                message_id=replay_id, order_id=message.order_id, destination=self.service,
                message_type=self.replay_type, sequence=message.sequence,
                trace_headers=message.trace_headers,
                payload={"order_id": message.order_id, "original": _original_message(message)},
            ))
            return replay_id

    async def accept_replay(self, session: AsyncSession, envelope: MessageEnvelope) -> None:
        payload = ReplayPayload.model_validate(envelope.payload)
        if payload.order_id != envelope.order_id or payload.original.order_id != envelope.order_id:
            raise ValueError("Replay order ID must match the original message")
        message = await session.get(self.inbox, payload.original.message_id, with_for_update=True)
        if (
            message is None or message.order_id != envelope.order_id
            or message.processed_at is not None or message.dead_lettered_at is None
            or message.replay_request_id != envelope.message_id
        ):
            return
        message.failed_attempts = 0
        message.dead_lettered_at = None
        message.next_attempt_at = None
        message.last_error = None
        message.replay_request_id = None


async def browse_rejected(
    amqp_url: str, service: str, *, requeue_id: str | None = None, limit: int = 500,
) -> list[dict]:
    """List parked broker deliveries, or send one of them back to the service queue."""
    connection = await connect(amqp_url, timeout=5)
    async with connection:
        channel = await connection.channel()
        queue = await channel.declare_queue(rejected_queue(service), durable=True)
        found: list[dict] = []
        # Unacknowledged messages return to the queue when the connection closes.
        for _ in range(limit):
            message = await queue.get(fail=False)
            if message is None:
                break
            entry = {
                "message_id": message.message_id,
                "error": str((message.headers or {}).get("x-error")),
                "body": message.body.decode(errors="replace")[:1000],
            }
            if requeue_id is None:
                found.append(entry)
            elif message.message_id == requeue_id:
                exchange = await channel.get_exchange(inbox_exchange(service), ensure=False)
                await exchange.publish(
                    Message(
                        body=message.body, content_type=message.content_type,
                        delivery_mode=DeliveryMode.PERSISTENT, message_id=message.message_id,
                        headers=message.headers,
                    ),
                    routing_key=COMMANDS, mandatory=True, timeout=5,
                )
                await message.ack()
                return [entry]
        return found


def run_dlq_cli(sessions: async_sessionmaker[AsyncSession], policy: InboxPolicy) -> int:
    parser = argparse.ArgumentParser(description=f"Inspect and replay dead letters in {policy.service}")
    commands = parser.add_subparsers(dest="action", required=True)
    list_command = commands.add_parser("list")
    list_command.add_argument("--limit", type=int, choices=range(1, 501), metavar="1..500", default=50)
    replay_command = commands.add_parser("replay")
    replay_command.add_argument("message_id", type=UUID)
    commands.add_parser("rejected")
    requeue_command = commands.add_parser("requeue")
    requeue_command.add_argument("message_id")
    args = parser.parse_args()

    async def run() -> int:
        if args.action in ("rejected", "requeue"):
            amqp_url = environ[f"{policy.service.upper()}_AMQP_URL"]
            requeue_id = args.message_id if args.action == "requeue" else None
            entries = await browse_rejected(amqp_url, policy.service, requeue_id=requeue_id)
            for entry in entries:
                print(json.dumps(entry, ensure_ascii=False))
            return 1 if requeue_id and not entries else 0

        async with sessions() as session:
            if args.action == "replay":
                replay_id = await policy.request_replay(session, args.message_id)
                if replay_id is None:
                    print("No unresolved dead letter with this message ID")
                    return 1
                print(replay_id)
                return 0

            inbox = policy.inbox
            statement = (
                select(inbox)
                .where(inbox.dead_lettered_at.is_not(None), inbox.processed_at.is_(None))
                .order_by(inbox.dead_lettered_at, inbox.message_id)
                .limit(args.limit)
            )
            for message in await session.scalars(statement):
                print(json.dumps({
                    "message_id": str(message.message_id), "order_id": message.order_id,
                    "message_type": message.message_type, "sequence": message.sequence,
                    "failed_attempts": message.failed_attempts, "error": message.last_error,
                    "dead_lettered_at": message.dead_lettered_at.isoformat(),
                    "replay_pending": message.replay_request_id is not None,
                    "auto_redrive_at": (
                        message.next_attempt_at.isoformat()
                        if message.message_type in policy.redrive_types and message.next_attempt_at else None
                    ),
                }))
        return 0

    return asyncio.run(run())
