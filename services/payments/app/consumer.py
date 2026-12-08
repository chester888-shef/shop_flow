import asyncio
from os import environ

from aio_pika.abc import AbstractIncomingMessage
from shopflow_common.messaging import MessageEnvelope, consume_messages
from shopflow_common.payment_events import (
    PAYMENT_AUTHORIZE,
    PAYMENT_CAPTURE,
    PAYMENT_COMPENSATE_CAPTURE,
    PAYMENT_REFUND,
    PAYMENT_VOID,
    CapturePaymentPayload,
    CompensateCapturePayload,
    RefundPaymentPayload,
    VoidPaymentPayload,
)

from app.db import session_factory
from app.inbox_retry import policy
from app.schemas import AuthorizePaymentPayload
from app.services import store_payment_command

QUEUE_NAME = "payments.commands"
COMMAND_PAYLOADS = {
    PAYMENT_AUTHORIZE: AuthorizePaymentPayload,
    PAYMENT_CAPTURE: CapturePaymentPayload,
    PAYMENT_COMPENSATE_CAPTURE: CompensateCapturePayload,
    PAYMENT_REFUND: RefundPaymentPayload,
    PAYMENT_VOID: VoidPaymentPayload,
}


async def handle_message(message: AbstractIncomingMessage) -> None:
    envelope = MessageEnvelope.model_validate_json(message.body)
    if envelope.message_type == policy.replay_type:
        async with session_factory().begin() as session:
            await policy.accept_replay(session, envelope)
        await message.ack()
        return

    schema = COMMAND_PAYLOADS.get(envelope.message_type)
    if schema is None:
        raise ValueError(f"Unsupported Payments command: {envelope.message_type}")
    payload = schema.model_validate(envelope.payload)
    if envelope.order_id != payload.order_id:
        raise ValueError("Payload order_id must match the envelope")

    async with session_factory()() as session:
        await store_payment_command(session, envelope, payload)
    await message.ack()


async def main() -> None:
    await consume_messages(environ["PAYMENTS_AMQP_URL"], QUEUE_NAME, handle_message)


if __name__ == "__main__":
    asyncio.run(main())
