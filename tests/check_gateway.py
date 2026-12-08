import sys
import time
from concurrent.futures import ThreadPoolExecutor

import httpx

PASSWORD = "smoke-fixture-password"
GATEWAY = "http://gateway:8000"


def login(client: httpx.Client, url: str, username: str, *, register: bool = False) -> dict[str, str]:
    credentials = {"username": username, "password": PASSWORD}
    if register:
        response = client.post(f"{url}/auth/register", json=credentials)
        assert response.status_code == 201, response.text
    response = client.post(f"{url}/auth/login", json=credentials)
    response.raise_for_status()
    return {"Authorization": f"Bearer {response.json()['access_token']}"}


def statuses(responses: list[httpx.Response]) -> list[int]:
    for response in responses:
        if response.status_code == 429:
            assert int(response.headers["Retry-After"]) > 0
    return sorted(response.status_code for response in responses)


def main(stage: str, order_id: str, first: str = GATEWAY, second: str = GATEWAY) -> None:
    path = f"/me/orders/{order_id}"
    with httpx.Client(timeout=12, trust_env=False) as client:
        if stage == "limits":
            token = login(client, first, "gateway-rate-user", register=True)
            urls = (first, second)

            def post(index: int) -> httpx.Response:
                return client.post(
                    urls[index % 2] + "/orders", json={},
                    headers={**token, "Idempotency-Key": f"rate-fixture-{index}"},
                )

            def get(index: int) -> httpx.Response:
                return client.get(urls[index % 2] + path, headers=token)

            with ThreadPoolExecutor(max_workers=10) as pool:
                assert statuses(list(pool.map(post, range(11)))) == [422] * 10 + [429]
                get_statuses = statuses(list(pool.map(get, range(91))))
                assert get_statuses == [404] * 90 + [429], get_statuses
            print("PASS: two Gateway replicas share 10 create-order and 100 total requests per minute")
            return

        owner = login(client, first, "smoke-success")
        if stage == "partial":
            for _ in range(4):
                partial = client.get(first + path, headers=owner)
                assert partial.status_code == 200, partial.text
                data = partial.json()
                assert data["partial"] and data["payment"] is None and data["unavailable"] == ["payments"]
                assert data["order"]["status"] == "CONFIRMED" and data["products"]
            circuits = client.get(first + "/health/details").json()["circuits"]
            assert circuits["payments"] == "open" and circuits["catalog"] == "closed"
            print("PASS: Payments outage returns partial data and opens its circuit")
            return

        if stage == "recovered":
            for _ in range(25):
                state = client.get(first + "/health/details").json()["circuits"]["payments"]
                if state == "half_open":
                    break
                time.sleep(0.5)
            else:
                raise AssertionError("Payments circuit did not allow a recovery probe")
            restored = client.get(first + path, headers=owner)
            assert restored.status_code == 200 and not restored.json()["partial"], restored.text
            assert client.get(first + "/health/details").json()["circuits"]["payments"] == "closed"
            print("PASS: the Payments circuit closes after a successful probe")
            return

        if stage != "complete":
            raise ValueError(f"Unsupported test stage: {stage}")
        response = client.get(first + path, headers=owner)
        assert response.status_code == 200, response.text
        data = response.json()
        assert data["order"]["status"] == "CONFIRMED" and data["order"]["history"]
        assert not data["partial"] and data["products"] == [
            {"product_id": 1, "name": "Smoke fixture", "quantity": 2},
        ]
        assert {entry["kind"] for entry in data["payment"]} == {"AUTHORIZE", "CAPTURE"}
        foreign = login(client, first, "gateway-other-user", register=True)
        denied = client.get(first + path, headers=foreign)
        assert denied.status_code == 404 and "payment" not in denied.json()
        print("PASS: the owner sees all sections and another user receives 404")


if __name__ == "__main__":
    main(*sys.argv[1:])
