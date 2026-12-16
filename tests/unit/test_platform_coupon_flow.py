"""Offline end-to-end regression for platform-wide coupons (shop_number=0)."""

from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
from typing import Any

import fakeredis.aioredis

from app.core.sharding import ShardingRouter
from app.core.snowflake import SnowflakeGenerator
from app.domain.schemas import (
    ClaimCouponRequest,
    CouponActionRequest,
    CouponLockRequest,
    CouponPreviewRequest,
)
from app.services.claim_service import ClaimService
from app.services.redemption_service import RedemptionService
from app.services.template_service import TemplateRule, TemplateService

LUA_DIR = Path(__file__).resolve().parents[2] / "app" / "domain" / "lua"


class FakeQueueRedisManager:
    def __init__(self, client: fakeredis.aioredis.FakeRedis) -> None:
        self.client = client
        self.jobs: list[tuple[str, dict[str, Any]]] = []
        self._scripts = {
            path.stem: client.register_script(path.read_text(encoding="utf-8"))
            for path in LUA_DIR.glob("*.lua")
        }

    def get_script(self, name: str) -> Any:
        return self._scripts[name]

    async def enqueue_job(self, function: str, *, job_id: str, **kwargs: Any) -> None:
        self.jobs.append((function, {"job_id": job_id, **kwargs}))


class FakeResult:
    def __init__(
        self,
        *,
        row: dict[str, Any] | None = None,
        rows: list[dict[str, Any]] | None = None,
        rowcount: int = 0,
    ) -> None:
        self._row = row
        self._rows = rows or []
        self.rowcount = rowcount

    def mappings(self) -> FakeResult:
        return self

    def one_or_none(self) -> dict[str, Any] | None:
        return dict(self._row) if self._row is not None else None

    def all(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self._rows]


class FakeSession:
    def __init__(self, store: dict[int, dict[str, Any]], lock: asyncio.Lock) -> None:
        self.store = store
        self.lock = lock
        self.statements: list[tuple[str, dict[str, Any]]] = []

    async def execute(self, statement: Any, params: dict[str, Any]) -> FakeResult:
        sql = str(statement)
        self.statements.append((sql, params))
        async with self.lock:
            if sql.startswith("SELECT") and "`status` = 0" in sql:
                rows = [
                    row
                    for row in self.store.values()
                    if row["user_id"] == params["user_id"] and row["status"] == 0
                ]
                return FakeResult(rows=rows)
            if sql.startswith("SELECT"):
                row = self.store.get(int(params["coupon_id"]))
                if row is None or row["user_id"] != params["user_id"]:
                    return FakeResult()
                return FakeResult(row=row)
            if sql.startswith("UPDATE") and "SET `status` = 3" in sql:
                row = self.store.get(int(params["coupon_id"]))
                if row is None or row["user_id"] != params["user_id"] or row["status"] != 0:
                    return FakeResult(rowcount=0)
                row["status"] = 3
                row["order_id"] = params["order_id"]
                return FakeResult(rowcount=1)
            if sql.startswith("UPDATE") and "SET `status` = 1" in sql:
                row = self.store.get(int(params["coupon_id"]))
                if (
                    row is None
                    or row["user_id"] != params["user_id"]
                    or row["status"] != 3
                    or row["order_id"] != params["order_id"]
                ):
                    return FakeResult(rowcount=0)
                row["status"] = 1
                return FakeResult(rowcount=1)
            if sql.startswith("UPDATE") and "SET `status` = :next_status" in sql:
                row = self.store.get(int(params["coupon_id"]))
                if (
                    row is None
                    or row["user_id"] != params["user_id"]
                    or row["status"] != 3
                    or row["order_id"] != params["order_id"]
                ):
                    return FakeResult(rowcount=0)
                row["status"] = params["next_status"]
                row["order_id"] = None
                row["locked_at"] = None
                return FakeResult(rowcount=1)
        raise AssertionError(f"unexpected SQL: {sql}")

    async def commit(self) -> None:
        return None


class FakeRouter:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.store = {int(row["id"]): dict(row) for row in rows}
        self.lock = asyncio.Lock()
        self._sharding = ShardingRouter()
        self.sessions: list[FakeSession] = []

    def route(self, logical_table: str, shard_key: int) -> Any:
        return self._sharding.route(logical_table, shard_key)

    @asynccontextmanager
    async def session(self, db_idx: int) -> Any:
        session = FakeSession(self.store, self.lock)
        self.sessions.append(session)
        yield session


def _coupon_row(coupon_id: int, template_id: int) -> dict[str, Any]:
    return {
        "id": coupon_id,
        "user_id": 101,
        "template_id": template_id,
        "shop_number": 0,
        "status": 0,
        "order_id": None,
        "locked_at": None,
        "used_at": None,
    }


async def _seed_platform_template(
    redis: fakeredis.aioredis.FakeRedis, template_id: int = 9001
) -> None:
    now = int(time.time())
    await redis.hset(
        f"coupon:tpl:meta:{template_id}",
        mapping={
            "template_id": str(template_id),
            "shop_number": "0",
            "name": "平台通用立减券",
            "coupon_type": "1",
            "threshold_amount": "0",
            "discount_amount": "20",
            "discount_rate": "",
            "valid_start_ts": str(now - 60),
            "valid_end_ts": str(now + 3600),
            "limit_per_user": "5",
            "status": "1",
        },
    )
    await redis.set(f"coupon:tpl:stock:{template_id}", 5)


async def test_platform_general_coupon_full_redemption_flow() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    await _seed_platform_template(redis)
    queue = FakeQueueRedisManager(redis)
    claim_service = ClaimService(ShardingRouter(), queue)  # type: ignore[arg-type]

    first = await claim_service.claim(ClaimCouponRequest(user_id=101, template_id=9001))
    second = await claim_service.claim(ClaimCouponRequest(user_id=101, template_id=9001))

    assert first.code == second.code == 0
    assert (first.claim_seq, second.claim_seq) == (1, 2)
    assert [job["shop_number"] for _function, job in queue.jobs] == [0, 0]

    router = FakeRouter([_coupon_row(5001, 9001), _coupon_row(5002, 9001)])
    template_service = TemplateService(router, queue, SnowflakeGenerator())  # type: ignore[arg-type]
    get_rule_calls: list[tuple[int, int]] = []
    original_get_rule = template_service.get_rule

    async def record_get_rule(template_id: int, shop_number: int) -> TemplateRule | None:
        get_rule_calls.append((template_id, shop_number))
        return await original_get_rule(template_id, shop_number)

    template_service.get_rule = record_get_rule  # type: ignore[method-assign]
    redemption = RedemptionService(router, template_service)

    preview = await redemption.preview(
        CouponPreviewRequest(user_id="101", shop_number="10001", order_amount="99.00")
    )

    assert [item.coupon_id for item in preview.available_coupons] == ["5001", "5002"]
    assert preview.best_coupon_id == "5001"
    assert preview.payable_amount == Decimal("79.00")

    locked = await redemption.lock(
        CouponLockRequest(user_id="101", coupon_id="5001", order_id="7001", order_amount="99.00")
    )
    assert locked.status == "LOCKED"

    redeemed = await redemption.redeem(
        CouponActionRequest(user_id="101", coupon_id="5001", order_id="7001")
    )
    assert redeemed.status == "USED"

    locked_for_release = await redemption.lock(
        CouponLockRequest(user_id="101", coupon_id="5002", order_id="7002", order_amount="99.00")
    )
    assert locked_for_release.status == "LOCKED"

    released = await redemption.release(
        CouponActionRequest(user_id="101", coupon_id="5002", order_id="7002")
    )
    assert released.status == "UNUSED"
    assert released.order_id == "7002"
    assert router.store[5001]["status"] == 1
    assert router.store[5002]["status"] == 0
    assert router.store[5002]["order_id"] is None

    assert len(get_rule_calls) >= 4
    assert all(shop_number == 0 for _template_id, shop_number in get_rule_calls)
    await redis.aclose()
