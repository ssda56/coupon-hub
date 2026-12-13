"""Unified async `@idempotent` decorator for REST APIs and ARQ workers.

Replaces SpringAOP + Redisson idempotent annotation:
- Scene `API`: blocks duplicate template creation (HTTP 409 on concurrent/repeated key).
- Scene `MQ`: skips already-consumed ARQ messages and releases key on failure for retry.
"""

from collections.abc import Awaitable, Callable
from enum import StrEnum
from functools import wraps
from typing import Any, ParamSpec, TypeVar
from uuid import uuid4

import redis.asyncio as aioredis

P = ParamSpec("P")
R = TypeVar("R")

RELEASE_IF_OWNER_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""

MARK_DONE_IF_OWNER_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('SET', KEYS[1], 'DONE', 'EX', tonumber(ARGV[2]))
end
return 0
"""


class IdempotentScene(StrEnum):
    API = "api"
    MQ = "mq"


class IdempotencyConflictError(RuntimeError):
    """Raised when a duplicate request hits an active or completed idempotent key."""

    def __init__(self, key: str, state: str) -> None:
        self.key = key
        self.state = state
        super().__init__(f"Duplicate request rejected for key={key} (state={state})")


def idempotent(
    *,
    scene: IdempotentScene,
    key_builder: Callable[..., str],
    redis_getter: Callable[..., aioredis.Redis],
    processing_ttl: int = 30,
    done_ttl: int = 86400,
    skip_return_value: Any = None,
) -> Callable[[Callable[P, Awaitable[R]]], Callable[P, Awaitable[R]]]:
    """Protect an async handler or worker task against duplicate execution.

    Args:
        scene: `API` raises `IdempotencyConflictError`; `MQ` returns `skip_return_value`
            when already `DONE` or raises when `PROCESSING` concurrently.
        key_builder: Extracts the logical idempotency key from decorated call args/kwargs.
        redis_getter: Extracts the `redis.asyncio.Redis` client from decorated call args/kwargs.
        processing_ttl: Lock TTL in seconds while execution is in progress.
        done_ttl: Retention TTL in seconds after execution succeeds.
        skip_return_value: Returned in `MQ` scene when message was already processed (`DONE`).
    """

    def decorator(func: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
        @wraps(func)
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            redis = redis_getter(*args, **kwargs)
            biz_key = key_builder(*args, **kwargs)
            full_key = f"idem:{scene.value}:{func.__name__}:{biz_key}"
            owner_token = f"PROCESSING:{uuid4().hex}"

            acquired = await redis.set(full_key, owner_token, nx=True, ex=processing_ttl)
            if not acquired:
                current = await redis.get(full_key) or "UNKNOWN"
                if scene is IdempotentScene.MQ and current == "DONE":
                    return skip_return_value
                raise IdempotencyConflictError(full_key, current)

            try:
                result = await func(*args, **kwargs)
            except Exception:
                await redis.eval(RELEASE_IF_OWNER_LUA, 1, full_key, owner_token)  # type: ignore[misc]
                raise

            await redis.eval(MARK_DONE_IF_OWNER_LUA, 1, full_key, owner_token, str(done_ttl))  # type: ignore[misc]
            return result

        return wrapper

    return decorator
