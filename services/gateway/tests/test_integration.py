"""Rate limits against a real Redis, shared by several Gateway replicas."""

import httpx
import pytest
from redis.asyncio import Redis
from testcontainers.community.redis import RedisContainer

from app import main
from app.rate_limit import AUTH_LIMIT, ORDER_LIMIT, REQUEST_LIMIT, client_limits, retry_after, user_limits

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def redis_url():
    with RedisContainer("redis:7-alpine") as container:
        yield f"redis://{container.get_container_host_ip()}:{container.get_exposed_port(6379)}/0"


@pytest.fixture
async def replicas(redis_url):
    """Two independent clients, as two Gateway processes would have."""
    first, second = Redis.from_url(redis_url), Redis.from_url(redis_url)
    await first.flushdb()
    yield first, second
    await first.aclose()
    await second.aclose()


async def test_order_limit_is_shared_by_replicas(replicas):
    admitted = [
        await retry_after(replicas[n % 2], user_limits("1", create_order=True)) == 0
        for n in range(ORDER_LIMIT + 1)
    ]
    assert admitted == [True] * ORDER_LIMIT + [False]
    # Rejected orders consumed nothing; other requests of the same user still pass.
    assert await retry_after(replicas[1], user_limits("1", create_order=False)) == 0
    assert await retry_after(replicas[0], user_limits("2", create_order=True)) == 0


async def test_request_limit_counts_every_request_of_a_user(replicas):
    results = [await retry_after(replicas[n % 2], user_limits("3", create_order=False))
               for n in range(REQUEST_LIMIT + 1)]
    assert results[:REQUEST_LIMIT] == [0] * REQUEST_LIMIT
    assert 0 < results[-1] <= 60  # Retry-After in seconds


class FakeUpstreams:
    async def request(self, *_args, **_kwargs):
        return httpx.Response(401, json={"detail": "Invalid credentials"})


async def test_password_guessing_is_limited_per_client_address(replicas):
    main.app.state.redis, main.app.state.upstreams = replicas[0], FakeUpstreams()
    transport = httpx.ASGITransport(app=main.app, client=("203.0.113.7", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://gateway") as client:
        statuses = [
            (await client.post("/auth/login", json={"username": f"user{n}", "password": "guess-1234"})).status_code
            for n in range(AUTH_LIMIT + 1)
        ]
        assert statuses == [401] * AUTH_LIMIT + [429]
    # Another address has its own budget.
    assert await retry_after(replicas[1], client_limits("198.51.100.1", "auth")) == 0
