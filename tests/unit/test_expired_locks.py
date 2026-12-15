"""Offline tests for the ARQ expired-lock cleanup cron."""

from __future__ import annotations

from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any

from app.core.sharding import ShardingRouter
from app.domain.schemas import CouponType
from app.services.template_service import TemplateRule
from app.worker.arq_worker import WorkerSettings, release_expired_locks


class FakeResult:
    def __init__(self, *, rows: list[dict[str, Any]] | None = None, rowcount: int = 0) -> None:
        self._rows = rows or []
        self.rowcount = rowcount

    def mappings(self) -> FakeResult:
        return self

    def all(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self._rows]


class FakeSession:
    def __init__(self, router: FakeRouter, db_idx: int) -> None:
        self.router = router
        self.db_idx = db_idx

    async def execute(self, statement: Any, params: dict[str, Any] | None = None) -> FakeResult:
        sql = str(statement)
        params = params or {}
        if sql.startswith("SELECT"):
            table_name = sql.split("FROM `", 1)[1].split("`", 1)[0]
            key = (self.db_idx, table_name)
            self.router.select_calls.append(key)
            return FakeResult(rows=self.router.expired.get(key, []))
        if sql.startswith("UPDATE"):
            table_name = sql.split("`")[1]
            key = (self.db_idx, table_name)
            self.router.update_calls += 1
            row = self.router.expired[key][0]
            if row["id"] != params["coupon_id"] or row["order_id"] != params["order_id"]:
                raise AssertionError((key, row, params))
            row["status"] = params["next_status"]
            row["order_id"] = None
            self.router.released_rows.append(row)
            self.router.expired[key].clear()
            return FakeResult(rowcount=1)
        raise AssertionError(sql)

    async def commit(self) -> None:
        return None


class FakeRouter:
    def __init__(self) -> None:
        self._sharding = ShardingRouter()
        self.expired: dict[tuple[int, str], list[dict[str, Any]]] = {}
        self.select_calls: list[tuple[int, str]] = []
        self.update_calls = 0
        self.released_rows: list[dict[str, Any]] = []
        for index, target in enumerate(self._sharding.all_targets("t_user_coupon"), start=1):
            self.expired[(target.db_idx, target.table_name)] = [
                {
                    "id": 9007199254740992 + index,
                    "template_id": 1 if index % 2 else 2,
                    "shop_number": 10001,
                    "order_id": 9007199254741092 + index,
                    "status": 3,
                }
            ]

    def all_targets(self, logical_table: str) -> list[Any]:
        return self._sharding.all_targets(logical_table)

    @asynccontextmanager
    async def session(self, db_idx: int) -> Any:
        assert db_idx in (0, 1)
        yield FakeSession(self, db_idx)


class FakeTemplates:
    def __init__(self) -> None:
        self.calls = 0

    async def get_rule(self, template_id: int, _shop_number: int) -> TemplateRule:
        self.calls += 1
        return TemplateRule(
            template_id=template_id,
            shop_number=10001,
            coupon_type=CouponType.INSTANT_DISCOUNT,
            threshold_amount=Decimal("0"),
            discount_amount=Decimal("10"),
            discount_rate=None,
            valid_start_ts=0,
            valid_end_ts=4_102_444_800 if template_id == 1 else 1,
            limit_per_user=1,
            status=1,
        )


async def test_release_expired_locks_scans_all_shards_and_uses_validity() -> None:
    router = FakeRouter()
    templates = FakeTemplates()
    assert sum(len(rows) for rows in router.expired.values()) == 8

    result = await release_expired_locks({"router": router, "template_service": templates})

    assert len(router.select_calls) == 8
    assert templates.calls == 8
    assert router.update_calls == 8
    assert result == {"released": 8}
    statuses = [row["status"] for row in router.released_rows]
    assert statuses.count(0) == 4
    assert statuses.count(2) == 4


def test_worker_registers_five_minute_release_cron() -> None:
    assert len(WorkerSettings.cron_jobs) == 1
    job = WorkerSettings.cron_jobs[0]
    assert job.name == "release_expired_locks"
    assert job.minute == {0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55}
