"""Initialize sharded databases (`coupon_db_0`, `coupon_db_1`) and 4 tables per DB on MySQL 8.4.

Usage:
    uv run python scripts/init_sharded_db.py
"""

import asyncio
import sys
from pathlib import Path
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core.config import Settings, get_settings

TEMPLATE_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS `{table}` (
    `id` BIGINT NOT NULL COMMENT 'Snowflake ID',
    `shop_number` BIGINT NOT NULL COMMENT 'Shard key: merchant shop ID',
    `name` VARCHAR(128) NOT NULL,
    `coupon_type` TINYINT NOT NULL COMMENT '1=instant, 2=threshold, 3=percent',
    `threshold_amount` DECIMAL(10, 2) NOT NULL DEFAULT 0.00,
    `discount_amount` DECIMAL(10, 2) NOT NULL DEFAULT 0.00,
    `discount_rate` DECIMAL(4, 2) NULL,
    `stock` INT NOT NULL,
    `limit_per_user` INT NOT NULL DEFAULT 1,
    `valid_start_time` DATETIME NOT NULL,
    `valid_end_time` DATETIME NOT NULL,
    `status` TINYINT NOT NULL DEFAULT 1 COMMENT '1=active, 0=disabled',
    `created_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    KEY `idx_shop_number` (`shop_number`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
"""

USER_COUPON_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS `{table}` (
    `id` BIGINT NOT NULL COMMENT 'Snowflake ID',
    `user_id` BIGINT NOT NULL COMMENT 'Shard key: user ID',
    `template_id` BIGINT NOT NULL,
    `shop_number` BIGINT NOT NULL,
    `claim_seq` INT NOT NULL DEFAULT 1 COMMENT 'Nth coupon claimed by this user for this template',
    `source` TINYINT NOT NULL DEFAULT 1 COMMENT '1=user_claim, 2=merchant_batch_push',
    `status` TINYINT NOT NULL DEFAULT 0 COMMENT '0=unused, 1=used, 2=expired, 3=locked',
    `order_id` BIGINT NULL COMMENT 'Bound order for TCC lock/redeem',
    `locked_at` DATETIME NULL,
    `used_at` DATETIME NULL,
    `claimed_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_user_tpl_src_seq` (`user_id`, `template_id`, `source`, `claim_seq`),
    KEY `idx_template_id` (`template_id`),
    KEY `idx_status_locked_at` (`status`, `locked_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
"""

COUPON_TASK_DDL = """
CREATE TABLE IF NOT EXISTS `t_coupon_task` (
    `id` BIGINT NOT NULL COMMENT 'Snowflake task ID',
    `template_id` BIGINT NOT NULL,
    `shop_number` BIGINT NOT NULL,
    `file_name` VARCHAR(255) NOT NULL,
    `status` VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    `total_rows` INT NOT NULL DEFAULT 0,
    `enqueued_rows` INT NOT NULL DEFAULT 0,
    `processed_rows` BIGINT NOT NULL DEFAULT 0,
    `persisted_rows` INT NOT NULL DEFAULT 0,
    `peak_rss_mb` DOUBLE NOT NULL DEFAULT 0.0,
    `error_message` TEXT NULL,
    `created_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    KEY `idx_template_status` (`template_id`, `status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
"""

COUPON_TASK_BATCH_DDL = """
CREATE TABLE IF NOT EXISTS `t_coupon_task_batch` (
    `task_id` BIGINT NOT NULL,
    `batch_id` VARCHAR(128) NOT NULL,
    `processed_rows` BIGINT NOT NULL,
    `inserted_rows` BIGINT NOT NULL,
    `created_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (`task_id`, `batch_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
"""


async def ensure_task_processed_column(conn: Any, db_name: str) -> None:
    """Add the processed-row counter to an existing task table exactly once."""
    result = await conn.execute(
        text(
            "SELECT COUNT(*) FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA = :db_name AND TABLE_NAME = 't_coupon_task' "
            "AND COLUMN_NAME = 'processed_rows'"
        ),
        {"db_name": db_name},
    )
    if int(result.scalar_one()) == 0:
        await conn.execute(
            text(
                "ALTER TABLE `t_coupon_task` ADD COLUMN `processed_rows` "
                "BIGINT NOT NULL DEFAULT 0 AFTER `enqueued_rows`"
            )
        )


async def _index_columns(
    conn: Any, db_name: str, table_name: str, index_name: str
) -> list[str] | None:
    result = await conn.execute(
        text(
            "SELECT COLUMN_NAME FROM information_schema.STATISTICS "
            "WHERE TABLE_SCHEMA = :db_name AND TABLE_NAME = :table_name "
            "AND INDEX_NAME = :index_name ORDER BY SEQ_IN_INDEX"
        ),
        {"db_name": db_name, "table_name": table_name, "index_name": index_name},
    )
    rows = result.fetchall()
    if not rows:
        return None
    return [str(row[0]) for row in rows]


async def ensure_user_coupon_unique_index(conn: Any, db_name: str, table_name: str) -> None:
    """Replace the legacy unique key with one that isolates claim sources."""
    expected = ["user_id", "template_id", "source", "claim_seq"]
    columns = await _index_columns(conn, db_name, table_name, "uk_user_tpl_src_seq")
    if columns is not None and columns != expected:
        raise RuntimeError(f"unexpected unique index structure on {db_name}.{table_name}")
    if columns is None:
        await conn.execute(
            text(
                f"ALTER TABLE `{table_name}` ADD UNIQUE KEY `uk_user_tpl_src_seq` "
                "(`user_id`, `template_id`, `source`, `claim_seq`)"
            )
        )
    legacy = await _index_columns(conn, db_name, table_name, "uk_user_tpl_seq")
    if legacy is not None:
        await conn.execute(text(f"ALTER TABLE `{table_name}` DROP INDEX `uk_user_tpl_seq`"))


async def _column_exists(conn: Any, db_name: str, table_name: str, column_name: str) -> bool:
    result = await conn.execute(
        text(
            "SELECT COUNT(*) FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA = :db_name AND TABLE_NAME = :table_name "
            "AND COLUMN_NAME = :column_name"
        ),
        {"db_name": db_name, "table_name": table_name, "column_name": column_name},
    )
    return int(result.scalar_one()) > 0


async def ensure_redemption_schema(conn: Any, db_name: str, table_name: str) -> None:
    """Add TCC redemption columns and the timeout-lock index exactly once."""
    column_ddl = {
        "order_id": "BIGINT NULL",
        "locked_at": "DATETIME NULL",
        "used_at": "DATETIME NULL",
    }
    for column_name, ddl in column_ddl.items():
        if not await _column_exists(conn, db_name, table_name, column_name):
            await conn.execute(text(f"ALTER TABLE `{table_name}` ADD COLUMN `{column_name}` {ddl}"))

    columns = await _index_columns(conn, db_name, table_name, "idx_status_locked_at")
    if columns is not None and columns != ["status", "locked_at"]:
        raise RuntimeError(f"unexpected timeout-lock index structure on {db_name}.{table_name}")
    if columns is None:
        await conn.execute(
            text(
                f"ALTER TABLE `{table_name}` ADD KEY `idx_status_locked_at` (`status`, `locked_at`)"
            )
        )


def validate_initialization_targets(settings: Settings) -> None:
    """Fail closed unless initialization is limited to the two approved cloud databases."""
    db_names = [settings.shard_db_name(idx) for idx in range(settings.db_shard_count)]
    if db_names != ["coupon_db_0", "coupon_db_1"]:
        raise RuntimeError("refusing to initialize databases outside coupon_db_0/coupon_db_1")
    if settings.table_shards_per_db != 4:
        raise RuntimeError("refusing to initialize a topology other than 2 databases x 4 tables")


async def main() -> None:
    settings = get_settings()
    validate_initialization_targets(settings)
    root_engine = create_async_engine(
        settings.build_mysql_url(None),
        pool_size=2,
        max_overflow=0,
        pool_timeout=10,
        pool_pre_ping=True,
        connect_args={"connect_timeout": 10, "init_command": "SET time_zone = '+08:00'"},
    )
    try:
        async with root_engine.begin() as conn:
            for db_idx in range(settings.db_shard_count):
                db_name = settings.shard_db_name(db_idx)
                await conn.execute(
                    text(
                        f"CREATE DATABASE IF NOT EXISTS `{db_name}` "
                        "DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;"
                    )
                )
    finally:
        await root_engine.dispose()

    for db_idx in range(settings.db_shard_count):
        db_name = settings.shard_db_name(db_idx)
        db_engine = create_async_engine(
            settings.build_mysql_url(db_name),
            pool_size=5,
            max_overflow=5,
            pool_timeout=10,
            pool_pre_ping=True,
            connect_args={"connect_timeout": 10, "init_command": "SET time_zone = '+08:00'"},
        )
        try:
            async with db_engine.begin() as conn:
                for tbl_idx in range(settings.table_shards_per_db):
                    await conn.execute(
                        text(TEMPLATE_TABLE_DDL.format(table=f"t_coupon_template_{tbl_idx}"))
                    )
                    await conn.execute(
                        text(USER_COUPON_TABLE_DDL.format(table=f"t_user_coupon_{tbl_idx}"))
                    )
                    await ensure_user_coupon_unique_index(conn, db_name, f"t_user_coupon_{tbl_idx}")
                    await ensure_redemption_schema(conn, db_name, f"t_user_coupon_{tbl_idx}")
                if db_idx == 0:
                    await conn.execute(text(COUPON_TASK_DDL))
                    await ensure_task_processed_column(conn, db_name)
                    await conn.execute(text(COUPON_TASK_BATCH_DDL))
        finally:
            await db_engine.dispose()
        print(
            f"Initialized {db_name} ({settings.table_shards_per_db} template/user_coupon tables)."
        )


if __name__ == "__main__":
    asyncio.run(main())
