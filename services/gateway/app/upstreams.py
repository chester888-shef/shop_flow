import asyncio
from os import environ
from time import monotonic

import httpx

FAILURE_LIMIT = 3
RECOVERY_SECONDS = 10
REQUEST_TIMEOUT = 2
ORDER_SUBMISSION_TIMEOUT = 10


class UpstreamUnavailable(Exception):
    pass


class CircuitBreaker:
    def __init__(self) -> None:
        self.failures = 0
        self.open_until: float | None = None
        self.probe_running = False
        self.generation = 0

    @property
    def state(self) -> str:
        if self.open_until is None:
            return "closed"
        return "open" if monotonic() < self.open_until else "half_open"

    def admit(self) -> int:
        state = self.state
        if state == "open" or self.probe_running:
            raise UpstreamUnavailable
        if state == "half_open":
            self.probe_running = True
        return self.generation

    def release_probe(self, generation: int) -> None:
        if generation == self.generation:
            self.probe_running = False

    def record(self, generation: int, *, failed: bool) -> None:
        if generation != self.generation:
            return
        self.probe_running = False
        if failed:
            self.failures += 1
            if self.open_until is not None or self.failures >= FAILURE_LIMIT:
                self.open_until = monotonic() + RECOVERY_SECONDS
                self.generation += 1
        else:
            self.failures = 0
            if self.open_until is not None:
                self.open_until = None
                self.generation += 1


class Upstreams:
    def __init__(self, client: httpx.AsyncClient) -> None:
        self.client = client
        self.urls = {
            service: environ[f"{service.upper()}_URL"].rstrip("/")
            for service in ("identity", "orders", "catalog", "payments")
        }
        self.breakers = {service: CircuitBreaker() for service in self.urls}
        self.token: str | None = None
        self.token_expires_at = 0.0
        self.token_lock = asyncio.Lock()

    async def request(self, service: str, method: str, path: str, **kwargs) -> httpx.Response:
        breaker = self.breakers[service]
        attempt = breaker.admit()
        timeout = (
            ORDER_SUBMISSION_TIMEOUT
            if (service, method, path) == ("orders", "POST", "/orders")
            else REQUEST_TIMEOUT
        )
        try:
            async with asyncio.timeout(timeout):
                response = await self.client.request(
                    method, self.urls[service] + path, timeout=timeout, **kwargs
                )
        except (httpx.RequestError, TimeoutError) as exc:
            breaker.record(attempt, failed=True)
            raise UpstreamUnavailable from exc
        except asyncio.CancelledError:
            breaker.release_probe(attempt)
            raise

        failed = response.status_code >= 500
        breaker.record(attempt, failed=failed)
        if failed:
            raise UpstreamUnavailable
        return response

    async def service_token(self) -> str:
        async with self.token_lock:
            if self.token is not None and self.token_expires_at > monotonic():
                return self.token
            response = await self.request(
                "identity", "POST", "/auth/token",
                auth=("gateway", environ["IDENTITY_GATEWAY_CLIENT_SECRET"]),
                data={"grant_type": "client_credentials", "scope": "catalog:read payments:read"},
            )
            if not response.is_success:
                raise UpstreamUnavailable
            try:
                token = response.json()
                self.token = token["access_token"]
                self.token_expires_at = monotonic() + token["expires_in"] - 10
            except (KeyError, TypeError, ValueError) as exc:
                raise UpstreamUnavailable from exc
            return self.token
