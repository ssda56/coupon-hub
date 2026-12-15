"""Offline tests for live shard counts and approved database isolation."""

from contextlib import asynccontextmanager
from typing import Any

from app.api.routes import _count_shard_rows
from app.core.sharding import ShardingRouter


class FakeResult:
    def scalar_one(self) -> int:
        return 1


class FakeSession:
    def __init__(self) -> None:
        self.tables: list[str] = []

    async def execute(self, statement: Any) -> FakeResult:
        self.tables.append(str(statement).split("`")[1])
        return FakeResult()


class FakeRouter:
    def __init__(self) -> None:
        self._router = ShardingRouter()
        self.sessions: list[FakeSession] = []

    def all_targets(self, logical_table: str) -> list[Any]:
        return self._router.all_targets(logical_table)

    @asynccontextmanager
    async def session(self, db_idx: int) -> Any:
        assert db_idx in (0, 1)
        session = FakeSession()
        self.sessions.append(session)
        yield session


async def test_live_shard_counts_query_all_eight_approved_targets() -> None:
    router = FakeRouter()

    rows = await _count_shard_rows(router, "t_user_coupon")

    assert len(rows) == 8
    assert sum(row["rows"] for row in rows) == 8
    assert {row["db"] for row in rows} == {"coupon_db_0", "coupon_db_1"}
    assert len(router.sessions) == 2
    assert {table for session in router.sessions for table in session.tables} == {
        f"t_user_coupon_{idx}" for idx in range(4)
    }
