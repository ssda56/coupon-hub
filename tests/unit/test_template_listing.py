"""Offline tests for template listing, Redis overlays, and claim-state ordering."""

from __future__ import annotations

import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import fakeredis.aioredis

from app.core.sharding import ShardingRouter
from app.core.snowflake import SnowflakeGenerator
from app.services.template_service import TemplateService

MYSQL_TZ = timezone(timedelta(hours=8))


class FakeResult:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def mappings(self) -> FakeResult:
        return self

    def all(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self._rows]


class FakeSession:
    def __init__(self, router: FakeRouter, db_idx: int) -> None:
        self.router = router
        self.db_idx = db_idx
        self.statements: list[tuple[str, dict[str, Any]]] = []

    async def execute(self, statement: Any, params: dict[str, Any]) -> FakeResult:
        sql = str(statement)
        self.statements.append((sql, params))
        table_name = sql.split("FROM `", 1)[1].split("`", 1)[0]
        rows = list(self.router.rows.get((self.db_idx, table_name), []))
        if "`status` = 1" in sql:
            rows = [row for row in rows if row["status"] == 1]
        if "shop_number" in params:
            if "`shop_number` IN (0, :shop_number)" in sql:
                rows = [row for row in rows if row["shop_number"] in (0, params["shop_number"])]
            else:
                rows = [row for row in rows if row["shop_number"] == params["shop_number"]]
        rows.sort(key=lambda row: int(row["id"]), reverse=True)
        return FakeResult(rows)


class FakeRouter:
    def __init__(self) -> None:
        self._sharding = ShardingRouter()
        self.rows: dict[tuple[int, str], list[dict[str, Any]]] = {}
        self.sessions: list[FakeSession] = []

    def route(self, logical_table: str, shard_key: int) -> Any:
        return self._sharding.route(logical_table, shard_key)

    def all_targets(self, logical_table: str) -> list[Any]:
        return self._sharding.all_targets(logical_table)

    @asynccontextmanager
    async def session(self, db_idx: int) -> Any:
        session = FakeSession(self, db_idx)
        self.sessions.append(session)
        yield session


class FakeRedisManager:
    def __init__(self, client: fakeredis.aioredis.FakeRedis) -> None:
        self.client = client


def _db_time(timestamp: int) -> datetime:
    return datetime.fromtimestamp(timestamp, tz=MYSQL_TZ).replace(tzinfo=None)


def _row(
    template_id: int,
    shop_number: int,
    *,
    status: int = 1,
    stock: int = 10,
    limit: int = 3,
    start_offset: int = -60,
    end_offset: int = 3600,
) -> dict[str, Any]:
    now = int(time.time())
    return {
        "id": template_id,
        "name": f"优惠券{template_id}",
        "shop_number": shop_number,
        "coupon_type": 1,
        "threshold_amount": Decimal("0"),
        "discount_amount": Decimal("10"),
        "discount_rate": None,
        "stock": stock,
        "limit_per_user": limit,
        "valid_start_time": _db_time(now + start_offset),
        "valid_end_time": _db_time(now + end_offset),
        "status": status,
    }


async def test_list_templates_single_shop_uses_redis_stock_and_claimed_count() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    router = FakeRouter()
    target = router.route("t_coupon_template", 10001)
    router.rows[(target.db_idx, target.table_name)] = [
        _row(9007199254740993, 10001, stock=10),
        _row(9007199254740995, 10001, stock=5),
    ]
    await redis.set("coupon:tpl:stock:9007199254740993", 7)
    await redis.hset("coupon:tpl:users:9007199254740993", "101", 2)
    service = TemplateService(router, FakeRedisManager(redis), SnowflakeGenerator())  # type: ignore[arg-type]

    result = await service.list_templates(shop_number=10001, user_id=101)

    assert [item.template_id for item in result] == ["9007199254740995", "9007199254740993"]
    assert result[1].remaining_stock == 7
    assert result[1].claimed_count == 2
    assert result[0].remaining_stock == 5
    assert result[0].claimed_count == 0
    assert result[0].name == "优惠券9007199254740995"
    assert len(router.sessions) == 1
    assert len(router.sessions[0].statements) == 2
    assert "`shop_number` IN (0, :shop_number)" in router.sessions[0].statements[0][0]
    await redis.aclose()


async def test_list_templates_fans_out_and_sorts_by_claim_state_priority() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    router = FakeRouter()
    specs = [
        (106, 10006, "DISABLED", {"status": 0}),
        (105, 10005, "ENDED", {"end_offset": -60}),
        (104, 10004, "SOLD_OUT", {"stock": 0}),
        (103, 10003, "LIMIT_REACHED", {"limit": 1}),
        (102, 10002, "UPCOMING", {"start_offset": 60}),
        (101, 10001, "AVAILABLE", {}),
    ]
    for template_id, shop_number, _state, overrides in specs:
        target = router.route("t_coupon_template", shop_number)
        router.rows[(target.db_idx, target.table_name)] = [
            _row(template_id, shop_number, **overrides)
        ]
    await redis.hset("coupon:tpl:users:103", "101", 1)
    service = TemplateService(router, FakeRedisManager(redis), SnowflakeGenerator())  # type: ignore[arg-type]

    result = await service.list_templates(user_id=101, active_only=False)

    assert [item.claim_state for item in result] == [
        "AVAILABLE",
        "UPCOMING",
        "LIMIT_REACHED",
        "SOLD_OUT",
        "ENDED",
        "DISABLED",
    ]
    assert len(router.sessions) == 2
    assert sum(len(session.statements) for session in router.sessions) == 8
    await redis.aclose()


async def test_list_templates_active_only_excludes_disabled_rows() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    router = FakeRouter()
    target = router.route("t_coupon_template", 10001)
    router.rows[(target.db_idx, target.table_name)] = [
        _row(101, 10001),
        _row(102, 10001, status=0),
    ]
    service = TemplateService(router, FakeRedisManager(redis), SnowflakeGenerator())  # type: ignore[arg-type]

    result = await service.list_templates(shop_number=10001)

    assert [item.template_id for item in result] == ["101"]
    await redis.aclose()


async def test_list_templates_for_shop_includes_platform_general_templates() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    router = FakeRouter()
    shop_target = router.route("t_coupon_template", 10002)
    platform_target = router.route("t_coupon_template", 0)
    router.rows[(shop_target.db_idx, shop_target.table_name)] = [
        _row(1110, 10002),
        _row(1111, 10002),
    ]
    router.rows[(platform_target.db_idx, platform_target.table_name)] = [
        _row(1100, 0),
        _row(1101, 0),
    ]
    service = TemplateService(router, FakeRedisManager(redis), SnowflakeGenerator())  # type: ignore[arg-type]

    result = await service.list_templates(shop_number=10002)

    assert [(item.shop_number, item.template_id) for item in result] == [
        ("0", "1101"),
        ("0", "1100"),
        ("10002", "1111"),
        ("10002", "1110"),
    ]
    assert all(
        "`shop_number` IN (0, :shop_number)" in sql for sql, _ in router.sessions[0].statements
    )
    await redis.aclose()


async def test_list_templates_for_platform_shop_returns_only_platform_templates() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    router = FakeRouter()
    platform_target = router.route("t_coupon_template", 0)
    shop_target = router.route("t_coupon_template", 10002)
    router.rows[(platform_target.db_idx, platform_target.table_name)] = [
        _row(1100, 0),
        _row(1101, 0),
    ]
    router.rows[(shop_target.db_idx, shop_target.table_name)] = [_row(1111, 10002)]
    service = TemplateService(router, FakeRedisManager(redis), SnowflakeGenerator())  # type: ignore[arg-type]

    result = await service.list_templates(shop_number=0)

    assert [(item.shop_number, item.template_id) for item in result] == [
        ("0", "1101"),
        ("0", "1100"),
    ]
    assert "`shop_number` = :shop_number" in router.sessions[0].statements[0][0]
    await redis.aclose()
