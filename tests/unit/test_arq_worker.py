"""Offline tests for idempotent ARQ persistence and permanent-failure compensation."""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import fakeredis.aioredis
import pytest

from app.core.sharding import ShardingRouter
from app.core.snowflake import SnowflakeGenerator
from app.worker.arq_worker import (
    _increment_task_progress,
    persist_batch_push,
    persist_user_coupon,
)

LUA_DIR = Path(__file__).resolve().parents[2] / "app" / "domain" / "lua"


class FakeResult:
    def __init__(self, *, rowcount: int = 1, scalar: Any = None) -> None:
        self.rowcount = rowcount
        self._scalar = scalar

    def scalar_one_or_none(self) -> Any:
        return self._scalar


class FakeSession:
    def __init__(self, router: FakeRouter, db_idx: int) -> None:
        self.router = router
        self.db_idx = db_idx
        self.statements: list[tuple[str, dict[str, Any]]] = []
        self.commits = 0

    async def execute(self, statement: Any, params: dict[str, Any]) -> FakeResult:
        sql = str(statement)
        self.statements.append((sql, params))
        if sql.startswith("INSERT IGNORE INTO `t_user_coupon_"):
            if "user_id" in params:
                key = (
                    params["user_id"],
                    params["template_id"],
                    1,
                    params["claim_seq"],
                )
                if self.router.fail_user_insert:
                    if self.router.visible_after_failure:
                        self.router.inserted_keys.add(key)
                    raise RuntimeError("simulated permanent DB failure")
                self.router.inserted_keys.add(key)
            return FakeResult(rowcount=self.router.batch_insert_rowcount)
        if sql.startswith("SELECT `id` FROM `t_user_coupon_"):
            if self.router.fail_select:
                raise ConnectionError("simulated network outage")
            key = (
                params["user_id"],
                params["template_id"],
                params["source"],
                params["claim_seq"],
            )
            return FakeResult(scalar=123 if key in self.router.inserted_keys else None)
        if sql.startswith("INSERT IGNORE INTO `t_coupon_task_batch`"):
            marker_key = (params["task_id"], params["batch_id"])
            if marker_key in self.router.batch_markers:
                return FakeResult(rowcount=0)
            self.router.batch_markers.add(marker_key)
            return FakeResult(rowcount=1)
        return FakeResult(rowcount=1)

    async def commit(self) -> None:
        self.commits += 1


class FakeRouter:
    def __init__(self) -> None:
        self._sharding = ShardingRouter()
        self.sessions: list[FakeSession] = []
        self.inserted_keys: set[tuple[int, int, int, int]] = set()
        self.batch_markers: set[tuple[int, str]] = set()
        self.fail_user_insert = False
        self.fail_select = False
        self.visible_after_failure = False
        self.batch_insert_rowcount = 1

    def route(self, logical_table: str, shard_key: int) -> Any:
        return self._sharding.route(logical_table, shard_key)

    @asynccontextmanager
    async def session(self, db_idx: int) -> Any:
        session = FakeSession(self, db_idx)
        self.sessions.append(session)
        yield session


class FakeRedisManager:
    def __init__(self, client: fakeredis.aioredis.FakeRedis) -> None:
        self.client = client
        self._scripts = {
            path.stem: client.register_script(path.read_text(encoding="utf-8"))
            for path in LUA_DIR.glob("*.lua")
        }

    def get_script(self, name: str) -> Any:
        return self._scripts[name]


def _ctx(router: FakeRouter, queue: FakeRedisManager, *, job_try: int = 1) -> dict[str, Any]:
    return {
        "router": router,
        "redis_manager": queue,
        "id_gen": SnowflakeGenerator(),
        "job_try": job_try,
    }


async def test_user_coupon_persistence_is_idempotent() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    router = FakeRouter()
    queue = FakeRedisManager(redis)
    ctx = _ctx(router, queue)
    kwargs = {
        "message_id": "claim:9001:101:1",
        "user_id": 101,
        "template_id": 9001,
        "shop_number": 10001,
        "claim_seq": 1,
    }

    first = await persist_user_coupon(ctx, **kwargs)
    second = await persist_user_coupon(ctx, **kwargs)

    assert first["status"] == "persisted"
    assert second == {"status": "skipped"}
    inserts = [
        s for session in router.sessions for s in session.statements if s[0].startswith("INSERT")
    ]
    assert len(inserts) == 1
    assert "t_user_coupon_1" in inserts[0][0]
    assert await redis.get("idem:mq:persist_user_coupon:claim:9001:101:1") == "DONE"
    await redis.aclose()


@pytest.mark.parametrize(("job_try", "should_rollback"), [(2, False), (3, True)])
async def test_user_coupon_rolls_back_only_on_final_failed_try(
    job_try: int, should_rollback: bool
) -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    await redis.set("coupon:tpl:stock:9001", 0)
    await redis.hset("coupon:tpl:users:9001", "101", 1)
    router = FakeRouter()
    router.fail_user_insert = True
    queue = FakeRedisManager(redis)

    with pytest.raises(RuntimeError, match="permanent DB failure"):
        await persist_user_coupon(
            _ctx(router, queue, job_try=job_try),
            message_id="claim:9001:101:1",
            user_id=101,
            template_id=9001,
            shop_number=10001,
            claim_seq=1,
        )

    assert await redis.get("coupon:tpl:stock:9001") == ("1" if should_rollback else "0")
    assert await redis.hget("coupon:tpl:users:9001", "101") == (None if should_rollback else "1")
    assert await redis.get("idem:mq:persist_user_coupon:claim:9001:101:1") is None
    await redis.aclose()


async def test_visible_commit_is_not_rolled_back_after_ambiguous_error() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    await redis.set("coupon:tpl:stock:9001", 0)
    await redis.hset("coupon:tpl:users:9001", "101", 1)
    router = FakeRouter()
    router.fail_user_insert = True
    router.visible_after_failure = True
    queue = FakeRedisManager(redis)

    result = await persist_user_coupon(
        _ctx(router, queue, job_try=3),
        message_id="claim:9001:101:1",
        user_id=101,
        template_id=9001,
        shop_number=10001,
        claim_seq=1,
    )

    assert result["status"] == "persisted"
    assert await redis.get("coupon:tpl:stock:9001") == "0"
    assert await redis.hget("coupon:tpl:users:9001", "101") == "1"
    await redis.aclose()


async def test_unknown_existence_never_rolls_back_redis() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    await redis.set("coupon:tpl:stock:9001", 0)
    await redis.hset("coupon:tpl:users:9001", "101", 1)
    router = FakeRouter()
    router.fail_user_insert = True
    router.fail_select = True
    queue = FakeRedisManager(redis)

    with pytest.raises(RuntimeError, match="permanent DB failure"):
        await persist_user_coupon(
            _ctx(router, queue, job_try=3),
            message_id="claim:9001:101:1",
            user_id=101,
            template_id=9001,
            shop_number=10001,
            claim_seq=1,
        )

    assert await redis.get("coupon:tpl:stock:9001") == "0"
    assert await redis.hget("coupon:tpl:users:9001", "101") == "1"
    await redis.aclose()


async def test_batch_push_groups_all_eight_shards_and_is_idempotent() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    router = FakeRouter()
    queue = FakeRedisManager(redis)
    ctx = _ctx(router, queue)
    kwargs = {
        "message_id": "batch:123:8",
        "task_id": 123,
        "template_id": 9001,
        "shop_number": 10001,
        "user_ids": list(range(8)),
    }

    first = await persist_batch_push(ctx, **kwargs)
    second = await persist_batch_push(ctx, **kwargs)

    assert first["count"] == 8
    assert second == {"status": "skipped"}
    inserts = [
        s
        for session in router.sessions
        for s in session.statements
        if s[0].startswith("INSERT IGNORE INTO `t_user_coupon_")
    ]
    updates = [
        s for session in router.sessions for s in session.statements if s[0].startswith("UPDATE")
    ]
    assert len(inserts) == 8
    shards = {
        (session.db_idx, sql.split("`")[1])
        for session in router.sessions
        for sql, _params in session.statements
        if sql.startswith("INSERT IGNORE INTO `t_user_coupon_")
    }
    assert len(shards) == 8
    assert len(updates) == 1
    assert updates[0][1]["processed"] == 8
    assert updates[0][1]["inserted"] == 8
    assert "processed_rows` >= `enqueued_rows" in updates[0][0]
    status_clause = updates[0][0].split("`status` = CASE", 1)[1]
    assert "persisted_rows" not in status_clause
    markers = [
        s
        for session in router.sessions
        for s in session.statements
        if s[0].startswith("INSERT IGNORE INTO `t_coupon_task_batch`")
    ]
    assert len(markers) == 1
    await redis.aclose()


async def test_all_duplicate_batch_rows_still_complete_processed_progress() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    router = FakeRouter()
    router.batch_insert_rowcount = 0
    queue = FakeRedisManager(redis)

    result = await persist_batch_push(
        _ctx(router, queue),
        message_id="batch:123:8",
        task_id=123,
        template_id=9001,
        shop_number=10001,
        user_ids=list(range(8)),
    )

    assert result["count"] == 0
    updates = [
        s for session in router.sessions for s in session.statements if s[0].startswith("UPDATE")
    ]
    assert len(updates) == 1
    assert updates[0][1]["processed"] == 8
    assert updates[0][1]["inserted"] == 0
    await redis.aclose()


async def test_duplicate_batch_marker_does_not_double_count_progress() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    router = FakeRouter()
    kwargs = {
        "task_id": 123,
        "batch_id": "batch:123:8",
        "processed_rows": 8,
        "inserted_rows": 8,
    }

    await _increment_task_progress(router, **kwargs)
    await _increment_task_progress(router, **kwargs)

    updates = [
        s for session in router.sessions for s in session.statements if s[0].startswith("UPDATE")
    ]
    assert len(updates) == 1
    await redis.aclose()
