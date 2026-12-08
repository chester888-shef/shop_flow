from shopflow_common import payment_events as pay, stock_events as stock
from shopflow_common.inbox import InboxPolicy

from app.models import InboxMessage, OutboxMessage

# Results that finish a compensation, and payment results that may require one
# (a late authorization must still be voided). Forward stock results wait for replay.
REDRIVE_TYPES = (
    pay.PAYMENT_AUTHORIZED, pay.PAYMENT_AUTHORIZATION_REJECTED, pay.PAYMENT_AUTHORIZATION_FAILED,
    pay.PAYMENT_CAPTURED, pay.PAYMENT_CAPTURE_REJECTED,
    pay.PAYMENT_VOIDED, pay.PAYMENT_REFUNDED, pay.PAYMENT_REFUND_REJECTED,
    stock.STOCK_RELEASED, stock.STOCK_RELEASE_REJECTED, stock.STOCK_RESTORED, stock.STOCK_RESTORE_REJECTED,
)
policy = InboxPolicy("orders", InboxMessage, OutboxMessage, redrive_types=REDRIVE_TYPES)
