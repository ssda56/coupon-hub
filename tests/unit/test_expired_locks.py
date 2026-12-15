"""Offline tests for the ARQ expired-lock cleanup cron."""

from __future__ import annotations

from contextlib import asynccontextmanager
from decimal import Decimal
from typing import Any

import pytest

import app.worker.arq_worker as arq_worker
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
        self.update_calls = 0

    async def execute(self, statement: Any, params: dict[str, Any] | None = None) -> FakeResult:
        sql = str(statement)
        params = params or {}
        if sql.startswith("SELECT"):
            table_name = sql.split("FROM `", 1)[1].split("`", 1)[0]
            key = (self.db_idx, table_name)
            last_id = int(params["last_id"])
            limit = int(sql.rsplit("LIMIT ", 1)[1])
            self.router.select_calls.append((key, last_id))
            rows = sorted(
                (
                    row
                    for row in self.router.expired.get(key, [])
                    if row["status"] == 3 and row["id"] > last_id
                ),
                key=lambda row: row["id"],
            )[:limit]
            return FakeResult(rows=rows)
        if sql.startswith("UPDATE"):
            table_name = sql.split("`")[1]
            key = (self.db_idx, table_name)
            self.router.update_calls += 1
            self.update_calls += 1
            row = next(row for row in self.router.expired[key] if row["id"] == params["coupon_id"])
            if row["order_id"] != params["order_id"]:
                raise AssertionError((key, row, params))
            row["status"] = params["next_status"]
            row["order_id"] = None
            self.router.released_rows.append(row)
            return FakeResult(rowcount=1)
        raise AssertionError(sql)

    async def commit(self) -> None:
        self.router.commit_calls += 1


class FakeRouter:
    def __init__(self, *, populate: bool = True) -> None:
        self._sharding = ShardingRouter()
        self.expired: dict[tuple[int, str], list[dict[str, Any]]] = {}
        self.select_calls: list[tuple[tuple[int, str], int]] = []
        self.update_calls = 0
        self.commit_calls = 0
        self.sessions: list[FakeSession] = []
        self.released_rows: list[dict[str, Any]] = []
        if populate:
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
        session = FakeSession(self, db_idx)
        self.sessions.append(session)
        yield session


class FakeTemplates:
    def __init__(self, *, missing: set[int] | None = None) -> None:
        self.missing = missing or set()
        self.calls: list[int] = []

    async def get_rule(self, template_id: int, _shop_number: int) -> TemplateRule | None:
        self.calls.append(template_id)
        if template_id in self.missing:
            return None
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


def _row(coupon_id: int, template_id: int, order_id: int | None) -> dict[str, Any]:
    return {
        "id": coupon_id,
        "template_id": template_id,
        "shop_number": 10001,
        "order_id": order_id,
        "status": 3,
    }


async def test_release_expired_locks_scans_all_shards_and_uses_validity() -> None:
    router = FakeRouter()
    templates = FakeTemplates()
    assert sum(len(rows) for rows in router.expired.values()) == 8

    result = await release_expired_locks({"router": router, "template_service": templates})

    assert len(router.select_calls) == 8
    assert templates.calls == [1, 2, 1, 2, 1, 2, 1, 2]
    assert router.update_calls == 8
    assert router.commit_calls == 8
    assert len(router.sessions) == 8
    assert result == {"released": 8}
    statuses = [row["status"] for row in router.released_rows]
    assert statuses.count(0) == 4
    assert statuses.count(2) == 4


async def test_cursor_pagination_skips_missing_templates_without_starvation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(arq_worker, "LOCK_BATCH_SIZE", 2)
    router = FakeRouter(populate=False)
    key = (0, "t_user_coupon_0")
    router.expired[key] = [
        _row(1, 999, 10),
        _row(2, 1, 20),
        _row(3, 2, 30),
    ]
    templates = FakeTemplates(missing={999})

    result = await release_expired_locks({"router": router, "template_service": templates})

    assert [last_id for key, last_id in router.select_calls if key == (0, "t_user_coupon_0")] == [
        0,
        2,
    ]
    assert templates.calls == [999, 1, 2]
    assert result == {"released": 2}
    assert router.update_calls == 2
    assert router.commit_calls == 2
    assert len([session for session in router.sessions if session.update_calls]) == 2
    assert [row["id"] for row in router.released_rows] == [2, 3]
    assert router.expired[key][0]["status"] == 3


async def test_null_order_id_is_skipped_without_blocking_later_rows() -> None:
    router = FakeRouter(populate=False)
    key = (0, "t_user_coupon_0")
    router.expired[key] = [_row(1, 1, None), _row(2, 1, 20)]

    result = await release_expired_locks({"router": router, "template_service": FakeTemplates()})

    assert result == {"released": 1}
    assert [row["id"] for row in router.released_rows] == [2]
    assert router.expired[key][0]["status"] == 3


def test_worker_registers_five_minute_release_cron() -> None:
    assert len(WorkerSettings.cron_jobs) == 1
    job = WorkerSettings.cron_jobs[0]
    assert job.name == "release_expired_locks"
    assert job.minute == {0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55}
