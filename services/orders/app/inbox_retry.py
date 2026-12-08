from shopflow_common.inbox import InboxPolicy

from app.models import InboxMessage, OutboxMessage

policy = InboxPolicy("orders", InboxMessage, OutboxMessage)
