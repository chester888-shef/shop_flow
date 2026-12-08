from shopflow_common.inbox import InboxPolicy
from shopflow_common.stock_events import RELEASE_RESERVATION, RESTORE_RESERVATION

from app.models import InboxMessage, OutboxMessage

# Compensations return stock: a dead letter is also retried automatically.
policy = InboxPolicy(
    "catalog", InboxMessage, OutboxMessage,
    redrive_types=(RELEASE_RESERVATION, RESTORE_RESERVATION),
)
