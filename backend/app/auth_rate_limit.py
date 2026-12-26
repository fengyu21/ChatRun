import hashlib
import logging
import math
import secrets
from dataclasses import dataclass

from app.auth import AccountError
from app.streaming.redis_streams import REDIS_ERRORS

logger = logging.getLogger(__name__)

RESERVE_SCRIPT = """
local now = redis.call('TIME')
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
local window_ms = tonumber(ARGV[1])
local token = ARGV[2]
local cutoff_ms = now_ms - window_ms
local max_wait_ms = 0

for i = 1, #KEYS do
    local limit = tonumber(ARGV[i + 2])
    redis.call('ZREMRANGEBYSCORE', KEYS[i], '-inf', cutoff_ms)
    local count = redis.call('ZCARD', KEYS[i])
    if count >= limit then
        local oldest = redis.call('ZRANGE', KEYS[i], 0, 0, 'WITHSCORES')
        local wait_ms = window_ms
        if #oldest >= 2 then
            wait_ms = math.max(
                1,
                math.min(window_ms, math.floor(tonumber(oldest[2]) + window_ms - now_ms))
            )
        end
        if wait_ms > max_wait_ms then
            max_wait_ms = wait_ms
        end
    end
end

if max_wait_ms > 0 then
    return {0, max_wait_ms}
end

for i = 1, #KEYS do
    redis.call('ZADD', KEYS[i], now_ms, token)
    redis.call('PEXPIRE', KEYS[i], window_ms + 1000)
end

return {1, 0}
"""

RELEASE_SCRIPT = """
local token = ARGV[1]
local removed = 0
for i = 1, #KEYS do
    removed = removed + redis.call('ZREM', KEYS[i], token)
end
return removed
"""


@dataclass(frozen=True)
class RateLimitReservation:
    backend: str
    keys: tuple[str, ...] = ()
    token: str | None = None
    local: object = None


def _key_digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:32]


def registration_rate_limit_key(prefix: str, schema: str, address: str) -> str:
    return f"{prefix}:{schema}:auth:reg:addr:{_key_digest(f'addr:{address}')}"


def login_rate_limit_keys(
    prefix: str, schema: str, name: str | None, address: str
) -> tuple[str, str]:
    name_value = "none" if name is None else f"user:{name}"
    namespace = f"{prefix}:{schema}"
    return (
        f"{namespace}:auth:login:name:{_key_digest(name_value)}",
        f"{namespace}:auth:login:addr:{_key_digest(f'addr:{address}')}",
    )


class _SharedSlidingWindowLimiter:
    def __init__(self, store, redis_prefix: str, local):
        self.store = store
        self.redis_prefix = redis_prefix
        self.local = local
        self.window_ms = max(1, int(round(local.window * 1000)))
        self.message = local.message

    async def _reserve_redis(
        self, keys: tuple[str, ...], limits: tuple[int, ...]
    ) -> RateLimitReservation | None:
        streams = self.store.streams
        if streams is None:
            return None
        token = secrets.token_hex(16)
        try:
            result = await streams.command(
                streams.client.eval,
                RESERVE_SCRIPT,
                len(keys),
                *keys,
                self.window_ms,
                token,
                *limits,
            )
        except REDIS_ERRORS as exc:
            logger.warning(
                "Redis auth rate limit reserve failed, using local fallback error_type=%s",
                type(exc).__name__,
            )
            return None
        if not isinstance(result, (list, tuple)) or len(result) != 2:
            logger.warning("Redis auth rate limit returned unexpected reply, using local fallback")
            return None
        try:
            allowed, wait_ms = int(result[0]), int(result[1])
        except (TypeError, ValueError):
            logger.warning("Redis auth rate limit returned invalid reply, using local fallback")
            return None
        if not allowed:
            retry_after = max(1, math.ceil(wait_ms / 1000))
            raise AccountError(429, self.message, retry_after=retry_after)
        return RateLimitReservation(backend="redis", keys=keys, token=token)

    async def _release_redis(self, reservation: RateLimitReservation) -> None:
        streams = self.store.streams
        if streams is None or not reservation.keys or reservation.token is None:
            return
        try:
            await streams.command(
                streams.client.eval,
                RELEASE_SCRIPT,
                len(reservation.keys),
                *reservation.keys,
                reservation.token,
            )
        except REDIS_ERRORS as exc:
            logger.warning(
                "Redis auth rate limit release failed error_type=%s",
                type(exc).__name__,
            )


class SharedRegistrationLimiter(_SharedSlidingWindowLimiter):
    def key(self, address: str) -> str:
        return registration_rate_limit_key(self.redis_prefix, self.store.schema, address)

    async def reserve(self, address: str) -> RateLimitReservation:
        reservation = await self._reserve_redis((self.key(address),), (self.local.limit,))
        if reservation is not None:
            return reservation
        local_reservation = self.local.reserve(address)
        return RateLimitReservation(backend="local", local=local_reservation)


class SharedLoginLimiter(_SharedSlidingWindowLimiter):
    def keys(self, name: str | None, address: str) -> tuple[str, str]:
        return login_rate_limit_keys(self.redis_prefix, self.store.schema, name, address)

    async def reserve(self, name: str | None, address: str) -> RateLimitReservation:
        reservation = await self._reserve_redis(self.keys(name, address), self.local.limits)
        if reservation is not None:
            return reservation
        local_reservation = self.local.reserve(name, address)
        return RateLimitReservation(backend="local", local=local_reservation)

    async def release(self, reservation: RateLimitReservation | None) -> None:
        if reservation is None:
            return
        if reservation.backend == "local":
            self.local.release(reservation.local)
            return
        if reservation.backend == "redis":
            await self._release_redis(reservation)
