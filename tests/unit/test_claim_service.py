"""Offline tests for atomic claim orchestration and enqueue-failure compensation."""

import time
from pathlib import Path
from typing import Any

import fakeredis.aioredis
import pytest

from app.core.sharding import ShardingRouter
from app.domain.schemas import ClaimCouponRequest
from app.services.claim_service import ClaimPersistenceError, ClaimService

LUA_DIR = Path(__file__).resolve().parents[2] / "app" / "domain" / "lua"


class FakeRedisManager:
    def __init__(self, client: fakeredis.aioredis.FakeRedis) -> None:
        self.client = client
        self.jobs: list[tuple[str, dict[str, Any]]] = []
        self.fail_enqueue = False
        self._scripts = {
            path.stem: client.register_script(path.read_text(encoding="utf-8"))
            for path in LUA_DIR.glob("*.lua")
        }

    def get_script(self, name: str) -> Any:
        return self._scripts[name]

    async def enqueue_job(self, function: str, *, job_id: str, **kwargs: Any) -> None:
        if self.fail_enqueue:
            raise ConnectionError("simulated ARQ outage")
        self.jobs.append((function, {"job_id": job_id, **kwargs}))


async def _seed_template(redis: fakeredis.aioredis.FakeRedis, template_id: int = 9001) -> None:
    now = int(time.time())
    await redis.hset(
        f"coupon:tpl:meta:{template_id}",
        mapping={
            "shop_number": "10001",
            "valid_start_ts": str(now - 60),
            "valid_end_ts": str(now + 3600),
            "limit_per_user": "1",
            "status": "1",
        },
    )
    await redis.set(f"coupon:tpl:stock:{template_id}", 2)


async def test_claim_enqueues_deterministic_job_and_enforces_limit() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    await _seed_template(redis)
    queue = FakeRedisManager(redis)
    service = ClaimService(ShardingRouter(), queue)  # type: ignore[arg-type]

    first = await service.claim(ClaimCouponRequest(user_id=101, template_id=9001))
    second = await service.claim(ClaimCouponRequest(user_id=101, template_id=9001))

    assert first.code == 0
    assert first.claim_seq == 1
    assert first.remaining_stock == 1
    assert first.message_id == "claim:9001:101:1"
    assert second.code == 4
    assert len(queue.jobs) == 1
    assert queue.jobs[0][0] == "persist_user_coupon"
    assert queue.jobs[0][1]["shop_number"] == 10001
    await redis.aclose()


async def test_enqueue_failure_rolls_back_stock_and_user_count() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    await _seed_template(redis)
    queue = FakeRedisManager(redis)
    queue.fail_enqueue = True
    service = ClaimService(ShardingRouter(), queue)  # type: ignore[arg-type]

    with pytest.raises(ClaimPersistenceError):
        await service.claim(ClaimCouponRequest(user_id=101, template_id=9001))

    assert await redis.get("coupon:tpl:stock:9001") == "2"
    assert await redis.hget("coupon:tpl:users:9001", "101") is None
    await redis.aclose()


async def test_missing_template_returns_not_found_without_enqueue() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    queue = FakeRedisManager(redis)
    service = ClaimService(ShardingRouter(), queue)  # type: ignore[arg-type]

    result = await service.claim(ClaimCouponRequest(user_id=101, template_id=9999))

    assert result.code == 1
    assert result.status == "TEMPLATE_NOT_FOUND"
    assert queue.jobs == []
    await redis.aclose()
