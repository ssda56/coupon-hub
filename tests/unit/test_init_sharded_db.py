"""Offline regression tests for idempotent sharded schema migrations."""

from typing import Any

import pytest

from scripts.init_sharded_db import (
    COUPON_TASK_DDL,
    USER_COUPON_TABLE_DDL,
    ensure_redemption_schema,
    ensure_task_processed_column,
    ensure_user_coupon_unique_index,
)


class FakeResult:
    def __init__(self, *, scalar: int = 0, rows: list[tuple[str]] | None = None) -> None:
        self._scalar = scalar
        self._rows = rows or []

    def scalar_one(self) -> int:
        return self._scalar

    def fetchall(self) -> list[tuple[str]]:
        return self._rows


class FakeConn:
    def __init__(self) -> None:
        self.processed_exists = False
        self.redemption_columns: set[str] = set()
        self.indexes: dict[str, list[str]] = {
            "uk_user_tpl_seq": ["user_id", "template_id", "claim_seq"],
        }
        self.statements: list[str] = []

    async def execute(self, statement: Any, params: dict[str, Any] | None = None) -> FakeResult:
        sql = str(statement)
        self.statements.append(sql)
        if "information_schema.COLUMNS" in sql:
            if params is not None and "column_name" in params:
                return FakeResult(
                    scalar=1 if params["column_name"] in self.redemption_columns else 0
                )
            return FakeResult(scalar=1 if self.processed_exists else 0)
        if "information_schema.STATISTICS" in sql:
            assert params is not None
            columns = self.indexes.get(params["index_name"])
            return FakeResult(rows=[(column,) for column in columns] if columns else [])
        if "ADD COLUMN `processed_rows`" in sql:
            self.processed_exists = True
        elif "ADD COLUMN `order_id`" in sql:
            self.redemption_columns.add("order_id")
        elif "ADD COLUMN `locked_at`" in sql:
            self.redemption_columns.add("locked_at")
        elif "ADD COLUMN `used_at`" in sql:
            self.redemption_columns.add("used_at")
        elif "ADD UNIQUE KEY `uk_user_tpl_src_seq`" in sql:
            self.indexes["uk_user_tpl_src_seq"] = [
                "user_id",
                "template_id",
                "source",
                "claim_seq",
            ]
        elif "DROP INDEX `uk_user_tpl_seq`" in sql:
            self.indexes.pop("uk_user_tpl_seq", None)
        elif "ADD KEY `idx_status_locked_at`" in sql:
            self.indexes["idx_status_locked_at"] = ["status", "locked_at"]
        return FakeResult()


def test_ddl_contains_processed_rows_and_source_unique_key() -> None:
    assert "`processed_rows` BIGINT NOT NULL DEFAULT 0" in COUPON_TASK_DDL
    assert (
        "`uk_user_tpl_src_seq` (`user_id`, `template_id`, `source`, `claim_seq`)"
        in USER_COUPON_TABLE_DDL
    )
    assert "`order_id` BIGINT NULL" in USER_COUPON_TABLE_DDL
    assert "`locked_at` DATETIME NULL" in USER_COUPON_TABLE_DDL
    assert "`used_at` DATETIME NULL" in USER_COUPON_TABLE_DDL
    assert "`idx_status_locked_at` (`status`, `locked_at`)" in USER_COUPON_TABLE_DDL
    assert "3=locked" in USER_COUPON_TABLE_DDL


async def test_processed_column_migration_is_idempotent() -> None:
    conn = FakeConn()

    await ensure_task_processed_column(conn, "coupon_db_0")
    await ensure_task_processed_column(conn, "coupon_db_0")

    alters = [sql for sql in conn.statements if sql.startswith("ALTER TABLE")]
    assert len(alters) == 1


async def test_source_unique_index_migration_adds_before_dropping_legacy() -> None:
    conn = FakeConn()

    await ensure_user_coupon_unique_index(conn, "coupon_db_0", "t_user_coupon_0")
    await ensure_user_coupon_unique_index(conn, "coupon_db_0", "t_user_coupon_0")

    alters = [sql for sql in conn.statements if sql.startswith("ALTER TABLE")]
    assert len(alters) == 2
    assert "ADD UNIQUE KEY `uk_user_tpl_src_seq`" in alters[0]
    assert "DROP INDEX `uk_user_tpl_seq`" in alters[1]
    assert "uk_user_tpl_seq" not in conn.indexes


async def test_source_unique_index_migration_rejects_wrong_structure() -> None:
    conn = FakeConn()
    conn.indexes["uk_user_tpl_src_seq"] = ["user_id", "template_id", "claim_seq"]

    with pytest.raises(RuntimeError, match="unexpected unique index structure"):
        await ensure_user_coupon_unique_index(conn, "coupon_db_0", "t_user_coupon_0")

    assert not any(sql.startswith("ALTER TABLE") for sql in conn.statements)


async def test_redemption_schema_migration_is_idempotent() -> None:
    conn = FakeConn()

    await ensure_redemption_schema(conn, "coupon_db_1", "t_user_coupon_2")
    await ensure_redemption_schema(conn, "coupon_db_1", "t_user_coupon_2")

    alters = [sql for sql in conn.statements if sql.startswith("ALTER TABLE")]
    assert len(alters) == 4
    assert sum("ADD COLUMN" in sql for sql in alters) == 3
    assert sum("ADD KEY `idx_status_locked_at`" in sql for sql in alters) == 1


async def test_redemption_schema_migration_rejects_wrong_index() -> None:
    conn = FakeConn()
    conn.redemption_columns = {"order_id", "locked_at", "used_at"}
    conn.indexes["idx_status_locked_at"] = ["locked_at", "status"]

    with pytest.raises(RuntimeError, match="unexpected timeout-lock index structure"):
        await ensure_redemption_schema(conn, "coupon_db_0", "t_user_coupon_0")
