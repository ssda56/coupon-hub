"""Offline tests for shared Redis/ARQ client lifecycle."""

import asyncio
from typing import Any
from unittest.mock import AsyncMock

import app.core.redis_client as redis_client
from app.core.config import Settings
from app.core.redis_client import RedisManager


async def test_concurrent_first_enqueue_creates_one_arq_pool(monkeypatch: Any) -> None:
    pool = AsyncMock()
    pool.enqueue_job.return_value = None
    created = 0

    async def fake_create_pool(_settings: Any) -> Any:
        nonlocal created
        created += 1
        await asyncio.sleep(0.01)
        return pool

    monkeypatch.setattr(redis_client, "create_pool", fake_create_pool)
    manager = RedisManager(Settings())

    await asyncio.gather(
        manager.enqueue_job("persist_user_coupon", job_id="a"),
        manager.enqueue_job("persist_user_coupon", job_id="b"),
    )

    assert created == 1
    assert pool.enqueue_job.await_count == 2
    await manager.close()
    pool.aclose.assert_awaited_once()
