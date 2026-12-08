"""Submit 200 independent orders to the real Gateway in the smoke environment."""
import asyncio

import httpx


async def main():
    limits = httpx.Limits(max_connections=200)
    async with httpx.AsyncClient(base_url="http://gateway:8000", limits=limits,
                                 timeout=30, trust_env=False) as client:
        tokens = []
        for user in range(20):
            credentials = {"username": f"stock-load-{user}", "password": "stock-load-password"}
            response = await client.post("/auth/register", json=credentials)
            response.raise_for_status()
            response = await client.post("/auth/login", json=credentials)
            response.raise_for_status()
            tokens.append(response.json()["access_token"])

        async def create(index):
            response = await client.post(
                "/orders", headers={
                    "Authorization": f"Bearer {tokens[index % len(tokens)]}",
                    "Idempotency-Key": f"stock-load-{index}",
                },
                json={"items": [{"product_id": 98005, "quantity": 1}], "latitude": 0, "longitude": 0},
            )
            assert response.status_code == 202, (index, response.status_code, response.text)
            return response.json()["order_id"]

        ids = await asyncio.gather(*(create(index) for index in range(200)))
        assert len(set(ids)) == 200
        print(",".join(str(int(order_id)) for order_id in ids))


asyncio.run(main())
