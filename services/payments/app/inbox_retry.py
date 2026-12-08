from shopflow_common.inbox import InboxPolicy
from shopflow_common.payment_events import PAYMENT_COMPENSATE_CAPTURE, PAYMENT_REFUND, PAYMENT_VOID

from app.models import InboxMessage, OutboxMessage

# Commands that return money: a dead letter is also retried automatically.
policy = InboxPolicy(
    "payments", InboxMessage, OutboxMessage,
    redrive_types=(PAYMENT_VOID, PAYMENT_COMPENSATE_CAPTURE, PAYMENT_REFUND),
)
