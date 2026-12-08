from math import ceil
from uuid import uuid4

from redis.asyncio import Redis

WINDOW_MS = 60_000
REQUEST_LIMIT = 100
ORDER_LIMIT = 10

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


async def retry_after(redis: Redis, user_id: str, *, create_order: bool) -> int:
    prefix = f"shopflow:rate-limit:{{{user_id}}}"
    keys = [f"{prefix}:all"]
    if create_order:
        keys.append(f"{prefix}:create-order")
    milliseconds = await redis.eval(
        SLIDING_WINDOW, len(keys), *keys, WINDOW_MS, uuid4().hex, REQUEST_LIMIT, ORDER_LIMIT,
    )
    return ceil(milliseconds / 1000)
