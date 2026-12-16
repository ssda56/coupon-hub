"""Offline tests for the TCC redemption state machine."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any

import pytest

from app.core.sharding import ShardingRouter
from app.domain.schemas import (
    CouponActionRequest,
    CouponLockRequest,
    CouponPreviewRequest,
    CouponType,
)
from app.services.redemption_service import CouponConflictError, RedemptionService
from app.services.template_service import TemplateRule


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


class FakeTemplates:
    def __init__(self, rules: dict[int, TemplateRule]) -> None:
        self.rules = rules
        self.calls: list[tuple[int, int]] = []

    async def get_rule(self, template_id: int, shop_number: int) -> TemplateRule | None:
        self.calls.append((template_id, shop_number))
        return self.rules.get(template_id)


def _row(coupon_id: int, template_id: int, shop_number: int = 10001) -> dict[str, Any]:
    return {
        "id": coupon_id,
        "user_id": 101,
        "template_id": template_id,
        "shop_number": shop_number,
        "status": 0,
        "order_id": None,
        "locked_at": None,
        "used_at": None,
    }


def _rule(
    template_id: int,
    *,
    shop_number: int = 10001,
    coupon_type: int = 1,
    threshold: Decimal = Decimal("0"),
    discount: Decimal = Decimal("20"),
    rate: Decimal | None = None,
    start: int = 0,
    end: int = 4_102_444_800,
    status: int = 1,
) -> TemplateRule:
    return TemplateRule(
        template_id=template_id,
        shop_number=shop_number,
        coupon_type=CouponType(coupon_type),
        threshold_amount=threshold,
        discount_amount=discount,
        discount_rate=rate,
        valid_start_ts=start,
        valid_end_ts=end,
        limit_per_user=1,
        status=status,
    )


async def test_preview_filters_and_sorts_available_coupons() -> None:
    router = FakeRouter(
        [
            _row(9007199254740993, 1),
            _row(9007199254740995, 2),
            _row(9007199254740997, 3, shop_number=9999),
            _row(9007199254740999, 4),
        ]
    )
    rules = {
        1: _rule(1, coupon_type=2, threshold=Decimal("100"), discount=Decimal("20")),
        2: _rule(2, discount=Decimal("50")),
        3: _rule(3, discount=Decimal("80")),
        4: _rule(4, end=1),
    }
    service = RedemptionService(router, FakeTemplates(rules))  # type: ignore[arg-type]

    result = await service.preview(
        CouponPreviewRequest(user_id="101", shop_number="10001", order_amount="150.00")
    )

    assert [item.coupon_id for item in result.available_coupons] == [
        "9007199254740995",
        "9007199254740993",
    ]
    assert result.best_coupon_id == "9007199254740995"
    assert result.payable_amount == Decimal("100.00")


async def test_lock_and_redeem_are_idempotent_for_same_order() -> None:
    coupon_id = "9007199254740993"
    order_id = "9007199254741093"
    router = FakeRouter([_row(int(coupon_id), 1)])
    service = RedemptionService(router, FakeTemplates({1: _rule(1)}))  # type: ignore[arg-type]

    locked = await service.lock(
        CouponLockRequest(
            user_id="101", coupon_id=coupon_id, order_id=order_id, order_amount="100.00"
        )
    )
    locked_retry = await service.lock(
        CouponLockRequest(
            user_id="101", coupon_id=coupon_id, order_id=order_id, order_amount="100.00"
        )
    )
    redeemed = await service.redeem(
        CouponActionRequest(user_id="101", coupon_id=coupon_id, order_id=order_id)
    )
    redeemed_retry = await service.redeem(
        CouponActionRequest(user_id="101", coupon_id=coupon_id, order_id=order_id)
    )

    assert locked.status == locked_retry.status == "LOCKED"
    assert redeemed.status == redeemed_retry.status == "USED"
    assert router.store[int(coupon_id)]["status"] == 1


async def test_concurrent_orders_cannot_double_spend_one_coupon() -> None:
    coupon_id = 9007199254740993
    router = FakeRouter([_row(coupon_id, 1)])
    service = RedemptionService(router, FakeTemplates({1: _rule(1)}))  # type: ignore[arg-type]

    results = await asyncio.gather(
        service.lock(
            CouponLockRequest(
                user_id="101", coupon_id=str(coupon_id), order_id="1", order_amount="100.00"
            )
        ),
        service.lock(
            CouponLockRequest(
                user_id="101", coupon_id=str(coupon_id), order_id="2", order_amount="100.00"
            )
        ),
        return_exceptions=True,
    )

    assert sum(isinstance(result, Exception) for result in results) == 1
    assert router.store[coupon_id]["status"] == 3
    assert router.store[coupon_id]["order_id"] in (1, 2)


@pytest.mark.parametrize(
    ("valid_end", "expected_status"), [(4_102_444_800, "UNUSED"), (1, "EXPIRED")]
)
async def test_release_transitions_to_unused_or_expired(
    valid_end: int, expected_status: str
) -> None:
    coupon_id = 9007199254740993
    router = FakeRouter([_row(coupon_id, 1)])
    service = RedemptionService(router, FakeTemplates({1: _rule(1, end=valid_end)}))  # type: ignore[arg-type]
    router.store[coupon_id]["status"] = 3
    router.store[coupon_id]["order_id"] = 7

    released = await service.release(
        CouponActionRequest(user_id="101", coupon_id=str(coupon_id), order_id="7")
    )
    released_retry = await service.release(
        CouponActionRequest(user_id="101", coupon_id=str(coupon_id), order_id="7")
    )

    assert released.status == released_retry.status == expected_status
    assert released.order_id == released_retry.order_id == "7"
    assert router.store[coupon_id]["order_id"] is None


async def test_redeem_rejects_unlocked_or_wrong_order() -> None:
    coupon_id = 9007199254740993
    router = FakeRouter([_row(coupon_id, 1)])
    service = RedemptionService(router, FakeTemplates({1: _rule(1)}))  # type: ignore[arg-type]

    with pytest.raises(CouponConflictError):
        await service.redeem(
            CouponActionRequest(user_id="101", coupon_id=str(coupon_id), order_id="7")
        )


@pytest.mark.parametrize(
    ("requested_shop", "expected_ids", "expected_best", "expected_payable"),
    [
        (
            "10001",
            ["9007199254741001", "9007199254741003"],
            "9007199254741001",
            Decimal("120.00"),
        ),
        (
            "10002",
            ["9007199254741005", "9007199254741001"],
            "9007199254741005",
            Decimal("100.00"),
        ),
    ],
)
async def test_preview_matches_platform_general_coupons_across_shops(
    requested_shop: str,
    expected_ids: list[str],
    expected_best: str,
    expected_payable: Decimal,
) -> None:
    platform_template_id = 10
    router = FakeRouter(
        [
            _row(9007199254741001, platform_template_id, shop_number=0),
            _row(9007199254741003, 11, shop_number=10001),
            _row(9007199254741005, 12, shop_number=10002),
            _row(9007199254741007, 13, shop_number=99999),
        ]
    )
    templates = FakeTemplates(
        {
            platform_template_id: _rule(
                platform_template_id, shop_number=0, discount=Decimal("30")
            ),
            11: _rule(11, shop_number=10001, discount=Decimal("20")),
            12: _rule(12, shop_number=10002, discount=Decimal("50")),
            13: _rule(13, shop_number=99999, discount=Decimal("80")),
        }
    )
    service = RedemptionService(router, templates)  # type: ignore[arg-type]

    result = await service.preview(
        CouponPreviewRequest(user_id="101", shop_number=requested_shop, order_amount="150.00")
    )

    assert [item.coupon_id for item in result.available_coupons] == expected_ids
    assert result.best_coupon_id == expected_best
    assert result.payable_amount == expected_payable
    assert (platform_template_id, 0) in templates.calls
    assert (platform_template_id, int(requested_shop)) not in templates.calls
