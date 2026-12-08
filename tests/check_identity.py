import sys
from concurrent.futures import ThreadPoolExecutor
from os import environ
from pathlib import Path

import httpx
import jwt

IDENTITY = "http://identity:8000"
PAYMENTS = "http://payments:8000"
OLD_TOKEN = Path("/tmp/shopflow-smoke-old.jwt")
NEW_TOKEN = Path("/tmp/shopflow-smoke-new.jwt")


def headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def client_token(client: httpx.Client, name: str, scope: str = "") -> httpx.Response:
    secret = environ.get(f"IDENTITY_{name.upper()}_CLIENT_SECRET", f"shopflow-{name}-local")
    return client.post(
        f"{IDENTITY}/auth/token", auth=(name, secret),
        data={"grant_type": "client_credentials", "scope": scope},
    )


def remember(path: Path, token: str) -> None:
    path.touch(mode=0o600, exist_ok=False)
    path.write_text(token)


def main(stage: str, order_id: str) -> None:
    endpoint = f"{PAYMENTS}/payments/{order_id}"
    with httpx.Client(timeout=10, trust_env=False) as client:
        if stage == "initial":
            credentials = {"username": "identity-smoke", "password": "test-fixture-password"}
            assert client.post(f"{IDENTITY}/auth/register", json=credentials).status_code == 201
            login = client.post(f"{IDENTITY}/auth/login", json=credentials)
            login.raise_for_status()
            old_refresh = login.json()["refresh_token"]
            assert client.get(endpoint).status_code == 401
            assert client.get(endpoint, headers=headers(login.json()["access_token"])).status_code == 403

            def refresh(token: str) -> httpx.Response:
                return client.post(f"{IDENTITY}/auth/refresh", json={"refresh_token": token})

            with ThreadPoolExecutor(max_workers=2) as pool:
                attempts = list(pool.map(refresh, [old_refresh, old_refresh]))
            assert sorted(response.status_code for response in attempts) == [200, 401]
            rotated = next(response.json()["refresh_token"] for response in attempts if response.status_code == 200)
            assert refresh(rotated).status_code == 401

            notifications = client_token(client, "notifications")
            notifications.raise_for_status()
            denied = client.get(endpoint, headers=headers(notifications.json()["access_token"]))
            assert denied.status_code == 403
            assert client_token(client, "notifications", "payments:read").status_code == 400
            gateway = client_token(client, "gateway", "payments:read")
            gateway.raise_for_status()
            old_access = gateway.json()["access_token"]
            assert client.get(endpoint, headers=headers(old_access)).status_code == 200
            remember(OLD_TOKEN, old_access)
            print("PASS: refresh reuse revokes the family, notifications cannot access Payments")

        elif stage == "rotated":
            old_access = OLD_TOKEN.read_text()
            gateway = client_token(client, "gateway", "payments:read")
            gateway.raise_for_status()
            new_access = gateway.json()["access_token"]
            expected = {jwt.get_unverified_header(token)["kid"] for token in (old_access, new_access)}
            jwks = client.get(f"{IDENTITY}/.well-known/jwks.json").json()["keys"]
            assert len(expected) == 2 and expected <= {key["kid"] for key in jwks}
            assert all("d" not in key for key in jwks)
            for token in (old_access, new_access):
                assert client.get(endpoint, headers=headers(token)).status_code == 200
            remember(NEW_TOKEN, new_access)
            print("PASS: both public keys and both tokens work during rotation")

        elif stage == "cached":
            for path in (OLD_TOKEN, NEW_TOKEN):
                assert client.get(endpoint, headers=headers(path.read_text())).status_code == 200
                path.unlink()
            print("PASS: Payments verifies both cached public keys with Identity stopped")

        else:
            raise ValueError(f"Unsupported test stage: {stage}")


if __name__ == "__main__":
    main(*sys.argv[1:])
