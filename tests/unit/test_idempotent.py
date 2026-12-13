"""Unit tests for unified `@idempotent` decorator (API & MQ scenes) using fakeredis."""

import fakeredis.aioredis
import pytest

from app.core.idempotent import IdempotencyConflictError, IdempotentScene, idempotent


async def test_api_idempotent_blocks_duplicate_and_allows_retry_after_error() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    calls = 0

    @idempotent(
        scene=IdempotentScene.API,
        key_builder=lambda req_id, fail=False: req_id,
        redis_getter=lambda req_id, fail=False: redis,
    )
    async def create_tpl(req_id: str, fail: bool = False) -> str:
        nonlocal calls
        calls += 1
        if fail:
            raise RuntimeError("transient db error")
        return f"created:{req_id}"

    # Failure releases lock so retry can succeed
    with pytest.raises(RuntimeError):
        await create_tpl("req-1", fail=True)
    assert await create_tpl("req-1", fail=False) == "created:req-1"
    assert calls == 2

    # Subsequent duplicate call with same key is rejected
    with pytest.raises(IdempotencyConflictError):
        await create_tpl("req-1", fail=False)
    assert calls == 2
    await redis.aclose()


async def test_mq_idempotent_skips_already_done_message() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    calls = 0

    @idempotent(
        scene=IdempotentScene.MQ,
        key_builder=lambda msg_id: msg_id,
        redis_getter=lambda msg_id: redis,
        skip_return_value={"skipped": True},
    )
    async def consume(msg_id: str) -> dict[str, bool]:
        nonlocal calls
        calls += 1
        return {"skipped": False}

    assert await consume("msg-42") == {"skipped": False}
    assert await consume("msg-42") == {"skipped": True}
    assert calls == 1
    await redis.aclose()
