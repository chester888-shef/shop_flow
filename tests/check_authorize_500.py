"""Submit the reserved order's actual Saga command to the Payments HTTP endpoint."""
import json
from os import environ
import sys

import httpx

body = json.loads(sys.argv[1])
with httpx.Client(timeout=10, trust_env=False) as client:
    token = client.post(
        "http://identity:8000/auth/token",
        auth=("orders", environ["IDENTITY_ORDERS_CLIENT_SECRET"]),
        data={"grant_type": "client_credentials", "scope": "payments:write"},
    )
    token.raise_for_status()
    headers = {"Authorization": "Bearer " + token.json()["access_token"],
               "Idempotency-Key": str(body["operation_id"])}
    url = "http://payments:8000/payments/authorize"
    expected = {"order_id": body["order_id"], "operation_id": body["operation_id"],
                "reason": "authorization_provider_error"}
    for _ in range(2):
        result = client.post(url, headers=headers, json=body)
        assert result.status_code == 500 and result.json() == expected, result.text
    conflict = client.post(url, headers=headers, json={**body, "amount_minor": body["amount_minor"] + 1})
    assert conflict.status_code == 422, conflict.text
print("PASS: HTTP authorize returned 500, replay returned the saved 500, changed amount returned 422")
