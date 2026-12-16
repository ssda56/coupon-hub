"""Offline tests for single-shard user coupon listing."""

from __future__ import annotations

import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from app.core.sharding import ShardingRouter
from app.domain.schemas import CouponType
from app.services.redemption_service import RedemptionService
from app.services.template_service import TemplateRule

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

    @asynccontextmanager
    async def session(self, db_idx: int) -> Any:
        session = FakeSession(self, db_idx)
        self.sessions.append(session)
        yield session


class FakeTemplates:
    def __init__(self, rules: dict[int, TemplateRule]) -> None:
        self.rules = rules

    async def get_rule(self, template_id: int, _shop_number: int) -> TemplateRule | None:
        return self.rules.get(template_id)


def _rule(template_id: int, *, expired: bool = False) -> TemplateRule:
    now = int(time.time())
    return TemplateRule(
        template_id=template_id,
        shop_number=10001,
        coupon_type=CouponType.THRESHOLD_DISCOUNT,
        threshold_amount=Decimal("100"),
        discount_amount=Decimal("20"),
        discount_rate=None,
        valid_start_ts=now - 120,
        valid_end_ts=now - 60 if expired else now + 3600,
        limit_per_user=1,
        status=1,
        name=f"优惠券{template_id}",
    )


def _coupon(
    coupon_id: int,
    template_id: int,
    status: int,
    order_id: int | None = None,
    *,
    shop_number: int = 10001,
) -> dict[str, Any]:
    return {
        "id": coupon_id,
        "template_id": template_id,
        "shop_number": shop_number,
        "status": status,
        "order_id": order_id,
        "claimed_at": datetime(2026, 1, 1, 8, 0),
    }


async def test_list_user_coupons_uses_one_shard_and_relabels_expired() -> None:
    router = FakeRouter()
    target = router.route("t_user_coupon", 101)
    router.rows[(target.db_idx, target.table_name)] = [
        _coupon(9007199254740993, 1, 0),
        _coupon(9007199254740995, 2, 0),
        _coupon(9007199254740997, 1, 3, 9007199254741097),
        _coupon(9007199254740999, 1, 1, 9007199254741099),
    ]
    service = RedemptionService(
        router,  # type: ignore[arg-type]
        FakeTemplates({1: _rule(1), 2: _rule(2, expired=True)}),  # type: ignore[arg-type]
    )

    result = await service.list_user_coupons(101)

    assert [item.coupon_id for item in result] == [
        "9007199254740999",
        "9007199254740997",
        "9007199254740995",
        "9007199254740993",
    ]
    assert [item.status for item in result] == ["USED", "LOCKED", "EXPIRED", "UNUSED"]
    assert result[1].order_id == "9007199254741097"
    assert result[3].order_id == ""
    assert result[3].name == "优惠券1"
    assert len(router.sessions) == 1
    assert router.sessions[0].db_idx == target.db_idx
    assert f"`{target.table_name}`" in router.sessions[0].statements[0][0]


async def test_list_user_coupons_applies_optional_shop_filter() -> None:
    router = FakeRouter()
    target = router.route("t_user_coupon", 101)
    router.rows[(target.db_idx, target.table_name)] = [_coupon(1, 1, 0)]
    service = RedemptionService(router, FakeTemplates({1: _rule(1)}))  # type: ignore[arg-type]

    await service.list_user_coupons(101, shop_number=10001)

    assert router.sessions[0].statements[0][1] == {"user_id": 101, "shop_number": 10001}
    assert "`shop_number` IN (0, :shop_number)" in router.sessions[0].statements[0][0]


async def test_list_user_coupons_for_shop_includes_platform_general_coupons() -> None:
    router = FakeRouter()
    target = router.route("t_user_coupon", 101)
    router.rows[(target.db_idx, target.table_name)] = [
        _coupon(1, 1, 0, shop_number=10002),
        _coupon(2, 2, 0, shop_number=0),
        _coupon(3, 3, 0, shop_number=10001),
    ]
    service = RedemptionService(router, FakeTemplates({1: _rule(1), 2: _rule(2)}))  # type: ignore[arg-type]

    result = await service.list_user_coupons(101, shop_number=10002)

    assert [(item.coupon_id, item.shop_number) for item in result] == [
        ("2", "0"),
        ("1", "10002"),
    ]


async def test_list_user_coupons_for_platform_shop_returns_only_platform_coupons() -> None:
    router = FakeRouter()
    target = router.route("t_user_coupon", 101)
    router.rows[(target.db_idx, target.table_name)] = [
        _coupon(1, 1, 0, shop_number=10002),
        _coupon(2, 2, 0, shop_number=0),
    ]
    service = RedemptionService(router, FakeTemplates({2: _rule(2)}))  # type: ignore[arg-type]

    result = await service.list_user_coupons(101, shop_number=0)

    assert [(item.coupon_id, item.shop_number) for item in result] == [("2", "0")]
    assert "`shop_number` = :shop_number" in router.sessions[0].statements[0][0]
