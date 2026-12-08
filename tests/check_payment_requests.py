"""Exercise persisted HTTP receipts with real Identity tokens and Payments workers."""
import asyncio
from os import environ
from uuid import uuid4

import httpx


async def main():
    async with httpx.AsyncClient(base_url="http://payments:8000", timeout=10) as client:
        async def token(name):
            response = await client.post(
                "http://identity:8000/auth/token",
                auth=(name, environ[f"IDENTITY_{name.upper()}_CLIENT_SECRET"]),
                data={"grant_type": "client_credentials"},
            )
            response.raise_for_status()
            return response.json()["access_token"]

        writer = await token("orders")
        reader = await token("gateway")

        async def send(action, key, body, credential=writer):
            return await client.post(
                f"/payments/{action}", json=body,
                headers={"Authorization": f"Bearer {credential}", "Idempotency-Key": key},
            )

        for order_id, actions in [(92001, ("authorize", "capture", "refund")),
                                  (92002, ("authorize", "void"))]:
            for action in actions:
                body = {"order_id": order_id, "operation_id": str(uuid4()), "amount_minor": 100}
                key = f"{order_id}-{action}"
                path = f"/payments/{action}"
                assert (await client.post(path, json=body, headers={"Idempotency-Key": key})).status_code == 401
                assert (await client.post(path, json=body, headers={"Authorization": f"Bearer {writer}"})).status_code == 422
                assert (await send(action, key, body, reader)).status_code == 403
                first, second = await asyncio.gather(send(action, key, body), send(action, key, body))
                assert first.status_code == second.status_code == 202, (first.text, second.text)
                assert first.json() == second.json() == {
                    "order_id": order_id, "operation_id": body["operation_id"],
                }
                assert (await send(action, key, {**body, "amount_minor": 101})).status_code == 422
                assert (await send(action, key + "-new", {**body, "amount_minor": 101})).status_code == 422
                other_action = "capture" if action == "authorize" else "authorize"
                assert (await send(other_action, key, body)).status_code == 422
    print("PASS: concurrent HTTP receipts, key and operation conflicts, restricted payment writes")


asyncio.run(main())
