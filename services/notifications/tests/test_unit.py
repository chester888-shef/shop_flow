import json
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.consumer import handle_message


@pytest.mark.parametrize("message_type, payload_order", [
    ("payment.captured.v1", 1), ("order.confirmed.v1", 2), ("order.cancelled.v1", 2),
])
async def test_foreign_or_inconsistent_events_are_not_accepted(message_type, payload_order):
    body = {"message_id": str(uuid4()), "order_id": 1, "message_type": message_type, "sequence": 1,
            "payload": {"order_id": payload_order, "user_id": 1, "total_minor": 100, "reason": "insufficient_stock"}}
    with pytest.raises(ValueError):
        await handle_message(SimpleNamespace(body=json.dumps(body).encode()))
