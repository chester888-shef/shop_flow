from math import ceil
from os import environ
from uuid import uuid4

from redis.asyncio import Redis

WINDOW_MS = 60_000
REQUEST_LIMIT = 100  # any request of one user
ORDER_LIMIT = 10  # POST /orders of one user
# /auth/* from one client address: slows down password guessing.
AUTH_LIMIT = int(environ.get("GATEWAY_AUTH_RATE_LIMIT", "20"))
ANONYMOUS_LIMIT = 100  # public catalog from one client address

# Sliding window log: one sorted set per limit, checked and updated atomically.
# Every key is checked first, so a rejected request consumes no quota.
SLIDING_WINDOW = """
local window = tonumber(ARGV[1])
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local retry_after = 0

for index, key in ipairs(KEYS) do
    redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
    if redis.call('ZCARD', key) >= tonumber(ARGV[index + 2]) then
        local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
        retry_after = math.max(retry_after, tonumber(oldest[2]) + window - now)
    end
end

if retry_after > 0 then
    return retry_after
end

for _, key in ipairs(KEYS) do
    redis.call('ZADD', key, now, ARGV[2])
    redis.call('PEXPIRE', key, window)
end

return 0
"""

Limits = list[tuple[str, int]]


def user_limits(user_id: str, *, create_order: bool) -> Limits:
    # The hash tag keeps both keys of one user in one Redis Cluster slot.
    prefix = f"shopflow:rate-limit:{{{user_id}}}"
    limits = [(f"{prefix}:all", REQUEST_LIMIT)]
    if create_order:
        limits.append((f"{prefix}:create-order", ORDER_LIMIT))
    return limits


def client_limits(address: str, scope: str) -> Limits:
    limit = AUTH_LIMIT if scope == "auth" else ANONYMOUS_LIMIT
    return [(f"shopflow:rate-limit:{{ip:{address}}}:{scope}", limit)]


async def retry_after(redis: Redis, limits: Limits) -> int:
    """Seconds until the request fits every limit; 0 means it was admitted and counted."""
    keys = [key for key, _ in limits]
    milliseconds = await redis.eval(
        SLIDING_WINDOW, len(keys), *keys, WINDOW_MS, uuid4().hex, *(limit for _, limit in limits),
    )
    return ceil(milliseconds / 1000)
