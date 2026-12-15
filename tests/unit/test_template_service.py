"""Offline tests for template persistence, API idempotency, and Redis warmup."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock

import fakeredis.aioredis
import pytest

from app.core.idempotent import IdempotencyConflictError
from app.core.sharding import ShardTarget
from app.core.snowflake import SnowflakeGenerator
from app.domain.schemas import CouponType, TemplateCreateRequest
from app.domain.validation_chain import TemplateValidationError
from app.services.template_service import TemplateService, TemplateWarmupError, _mysql_datetime


class FakeSession:
    def __init__(self) -> None:
        self.statements: list[tuple[str, dict[str, Any]]] = []
        self.commits = 0

    async def execute(self, statement: Any, params: dict[str, Any]) -> None:
        self.statements.append((str(statement), params))

    async def commit(self) -> None:
        self.commits += 1


class FakeRouter:
    def __init__(self) -> None:
        self.session_obj = FakeSession()
        self.target = ShardTarget(3, 0, 3, "coupon_db_0", "t_coupon_template_3")

    def route(self, logical_table: str, shard_key: int) -> ShardTarget:
        assert logical_table == "t_coupon_template"
        assert shard_key == 10001
        return self.target

    @asynccontextmanager
    async def session(self, db_idx: int) -> Any:
        assert db_idx == 0
        yield self.session_obj


class FakeRedisManager:
    def __init__(self, client: fakeredis.aioredis.FakeRedis) -> None:
        self.client = client


def _request() -> TemplateCreateRequest:
    now = datetime.now(tz=UTC)
    return TemplateCreateRequest(
        name="  满100减20  ",
        shop_number=10001,
        coupon_type=CouponType.THRESHOLD_DISCOUNT,
        threshold_amount=Decimal("100.00"),
        discount_amount=Decimal("20.00"),
        stock=50,
        limit_per_user=2,
        valid_start_time=now,
        valid_end_time=now + timedelta(days=1),
    )


async def test_template_is_persisted_to_route_and_warmed_in_redis() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    router = FakeRouter()
    service = TemplateService(router, FakeRedisManager(redis), SnowflakeGenerator())  # type: ignore[arg-type]

    response = await service.create_template(_request())

    assert response.shard_db == "coupon_db_0"
    assert response.shard_table == "t_coupon_template_3"
    assert router.session_obj.commits == 1
    sql, params = router.session_obj.statements[0]
    assert "INSERT INTO `t_coupon_template_3`" in sql
    assert params["id"] == int(response.template_id)
    assert params["name"] == "满100减20"
    assert await redis.get(f"coupon:tpl:stock:{response.template_id}") == "50"
    assert await redis.hget(f"coupon:tpl:meta:{response.template_id}", "limit_per_user") == "2"
    assert (
        await redis.hget(f"coupon:tpl:meta:{response.template_id}", "threshold_amount") == "100.00"
    )
    assert await redis.hget(f"coupon:tpl:meta:{response.template_id}", "discount_amount") == "20.00"
    assert await redis.hget(f"coupon:tpl:meta:{response.template_id}", "discount_rate") == ""
    assert await redis.ttl(f"coupon:tpl:stock:{response.template_id}") > 0
    assert await redis.ttl(f"coupon:tpl:meta:{response.template_id}") > 0
    await redis.aclose()


class MappingResult:
    def __init__(self, row: dict[str, Any]) -> None:
        self._row = row

    def mappings(self) -> MappingResult:
        return self

    def one_or_none(self) -> dict[str, Any]:
        return self._row


class RuleSession:
    def __init__(self) -> None:
        self.statements: list[tuple[str, dict[str, Any]]] = []

    async def execute(self, statement: Any, params: dict[str, Any]) -> MappingResult:
        self.statements.append((str(statement), params))
        return MappingResult(
            {
                "id": 9001,
                "name": "满100减20",
                "shop_number": 10001,
                "coupon_type": 2,
                "threshold_amount": Decimal("100.00"),
                "discount_amount": Decimal("20.00"),
                "discount_rate": None,
                "valid_start_time": datetime(2026, 1, 1, 8, 0),
                "valid_end_time": datetime(2026, 1, 2, 8, 0),
                "limit_per_user": 3,
                "status": 1,
            }
        )


class RuleRouter:
    def __init__(self) -> None:
        self.session_obj = RuleSession()

    def route(self, logical_table: str, shard_key: int) -> ShardTarget:
        assert logical_table == "t_coupon_template"
        assert shard_key == 10001
        return ShardTarget(3, 0, 3, "coupon_db_0", "t_coupon_template_3")

    @asynccontextmanager
    async def session(self, db_idx: int) -> Any:
        assert db_idx == 0
        yield self.session_obj


async def test_get_rule_prefers_complete_redis_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    await redis.hset(
        "coupon:tpl:meta:9001",
        mapping={
            "shop_number": "10001",
            "coupon_type": "2",
            "threshold_amount": "100.00",
            "discount_amount": "20.00",
            "discount_rate": "",
            "valid_start_ts": "100",
            "valid_end_ts": "200",
            "limit_per_user": "3",
            "status": "1",
            "name": "满100减20",
        },
    )
    service = TemplateService(RuleRouter(), FakeRedisManager(redis), SnowflakeGenerator())  # type: ignore[arg-type]
    cache_spy = AsyncMock()
    monkeypatch.setattr(service, "_cache_rule", cache_spy)

    rule = await service.get_rule(9001, 10001)

    assert rule is not None
    assert rule.threshold_amount == Decimal("100.00")
    assert rule.limit_per_user == 3
    assert rule.valid_start_ts == 100
    cache_spy.assert_not_awaited()
    await redis.aclose()


async def test_get_rule_cache_miss_routes_one_template_shard_and_backfills() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    router = RuleRouter()
    service = TemplateService(router, FakeRedisManager(redis), SnowflakeGenerator())  # type: ignore[arg-type]

    rule = await service.get_rule(9001, 10001)

    assert rule is not None
    assert rule.limit_per_user == 3
    assert rule.name == "满100减20"
    assert len(router.session_obj.statements) == 1
    sql, params = router.session_obj.statements[0]
    select_columns = sql.split(" FROM ", 1)[0]
    assert "`valid_end_time`, `limit_per_user`, `status`" in select_columns
    assert "FROM `t_coupon_template_3`" in sql
    assert params == {"id": 9001}
    assert await redis.hget("coupon:tpl:meta:9001", "discount_amount") == "20.00"
    assert await redis.hget("coupon:tpl:meta:9001", "limit_per_user") == "3"
    assert await redis.hget("coupon:tpl:meta:9001", "name") == "满100减20"
    await redis.aclose()


async def test_invalid_request_is_rejected_before_idempotency_lock_or_db() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    router = FakeRouter()
    service = TemplateService(router, FakeRedisManager(redis), SnowflakeGenerator())  # type: ignore[arg-type]
    invalid = _request().model_copy(update={"discount_amount": Decimal("120.00")})

    with pytest.raises(TemplateValidationError):
        await service.create_template(invalid, idempotency_key="invalid-request")

    assert router.session_obj.statements == []
    assert await redis.get("idem:api:_create_template_idempotent:invalid-request") is None
    await redis.aclose()


async def test_same_idempotency_key_is_rejected_after_first_success() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    router = FakeRouter()
    service = TemplateService(router, FakeRedisManager(redis), SnowflakeGenerator())  # type: ignore[arg-type]

    first = await service.create_template(_request(), idempotency_key="merchant-request-1")
    with pytest.raises(IdempotencyConflictError):
        await service.create_template(_request(), idempotency_key="merchant-request-1")

    assert len(router.session_obj.statements) == 1
    assert await redis.get("coupon:tpl:idempotency:merchant-request-1") == str(first.template_id)
    await redis.aclose()


async def test_retry_after_warmup_failure_reuses_snowflake_id() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    router = FakeRouter()
    service = TemplateService(router, FakeRedisManager(redis), SnowflakeGenerator())  # type: ignore[arg-type]
    original_warmup = service._warmup_template
    attempts = 0

    async def fail_once(template_id: int, req: TemplateCreateRequest) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise TemplateWarmupError("simulated redis outage")
        await original_warmup(template_id, req)

    service._warmup_template = fail_once  # type: ignore[method-assign]
    with pytest.raises(TemplateWarmupError):
        await service.create_template(_request(), idempotency_key="merchant-request-2")

    response = await service.create_template(_request(), idempotency_key="merchant-request-2")
    assert len(router.session_obj.statements) == 2
    assert router.session_obj.statements[0][1]["id"] == int(response.template_id)
    assert router.session_obj.statements[1][1]["id"] == int(response.template_id)
    assert "ON DUPLICATE KEY UPDATE" in router.session_obj.statements[1][0]
    assert await redis.get(f"coupon:tpl:stock:{response.template_id}") == "50"
    await redis.aclose()


def test_mysql_datetime_is_normalized_to_utc_plus_eight() -> None:
    assert _mysql_datetime(datetime(2026, 1, 1, 0, 0, tzinfo=UTC)) == datetime(2026, 1, 1, 8, 0)
    assert _mysql_datetime(datetime(2026, 1, 1, 0, 0)) == datetime(2026, 1, 1, 8, 0)
