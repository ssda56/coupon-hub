"""Initialize sharded databases (`coupon_db_0`, `coupon_db_1`) and 4 tables per DB on MySQL 8.4.

Usage:
    uv run python scripts/init_sharded_db.py
"""

import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.config import get_settings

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
    `status` TINYINT NOT NULL DEFAULT 0 COMMENT '0=unused, 1=used, 2=expired',
    `claimed_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_user_tpl_seq` (`user_id`, `template_id`, `claim_seq`),
    KEY `idx_template_id` (`template_id`)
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
    `persisted_rows` INT NOT NULL DEFAULT 0,
    `peak_rss_mb` DOUBLE NOT NULL DEFAULT 0.0,
    `error_message` TEXT NULL,
    `created_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    `updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`id`),
    KEY `idx_template_status` (`template_id`, `status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
"""


async def main() -> None:
    settings = get_settings()
    root_engine = create_async_engine(settings.build_mysql_url(None))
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
        db_engine = create_async_engine(settings.build_mysql_url(db_name))
        try:
            async with db_engine.begin() as conn:
                for tbl_idx in range(settings.table_shards_per_db):
                    await conn.execute(
                        text(TEMPLATE_TABLE_DDL.format(table=f"t_coupon_template_{tbl_idx}"))
                    )
                    await conn.execute(
                        text(USER_COUPON_TABLE_DDL.format(table=f"t_user_coupon_{tbl_idx}"))
                    )
                if db_idx == 0:
                    await conn.execute(text(COUPON_TASK_DDL))
        finally:
            await db_engine.dispose()
        print(
            f"Initialized {db_name} ({settings.table_shards_per_db} template/user_coupon tables)."
        )


if __name__ == "__main__":
    asyncio.run(main())
