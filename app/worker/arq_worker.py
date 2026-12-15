"""ARQ worker entrypoint for idempotent async DB persistence (claims & Excel batch pushes)."""

import time
from collections import defaultdict
from typing import Any

from arq.connections import RedisSettings
from arq.cron import cron
from sqlalchemy import text

from app.core.config import get_settings
from app.core.idempotent import IdempotentScene, idempotent
from app.core.logging import configure_logging, get_logger
from app.core.redis_client import RedisManager, build_redis_settings
from app.core.sharding import ShardingRouter
from app.core.snowflake import SnowflakeGenerator
from app.services.template_service import TemplateService

logger = get_logger(__name__)
MAX_TRIES = 3
LOCK_TIMEOUT_MINUTES = 30
LOCK_BATCH_SIZE = 500
MAX_LOCK_BATCHES_PER_SHARD = 20


def _message_key(_ctx: dict[str, Any], *, message_id: str, **_kwargs: Any) -> str:
    return message_id


def _worker_redis(ctx: dict[str, Any], **_kwargs: Any) -> Any:
    return ctx["redis_manager"].client


@idempotent(
    scene=IdempotentScene.MQ,
    key_builder=_message_key,
    redis_getter=_worker_redis,
    skip_return_value={"status": "skipped"},
    done_ttl=86400,
    processing_ttl=55,
)
async def persist_user_coupon(
    ctx: dict[str, Any],
    *,
    message_id: str,
    user_id: int,
    template_id: int,
    shop_number: int,
    claim_seq: int,
) -> dict[str, Any]:
    """Persist one Lua-approved claim and compensate Redis only on the final failed try."""
    router: ShardingRouter = ctx["router"]
    id_gen: SnowflakeGenerator = ctx["id_gen"]
    target = router.route("t_user_coupon", user_id)
    try:
        async with router.session(target.db_idx) as session:
            await session.execute(
                text(
                    f"INSERT IGNORE INTO `{target.table_name}` "
                    "(`id`, `user_id`, `template_id`, `shop_number`, `claim_seq`, `source`) "
                    "VALUES (:id, :user_id, :template_id, :shop_number, :claim_seq, 1)"
                ),
                {
                    "id": id_gen.next_id(),
                    "user_id": user_id,
                    "template_id": template_id,
                    "shop_number": shop_number,
                    "claim_seq": claim_seq,
                },
            )
            await session.commit()
    except Exception:
        exists = await _coupon_exists(router, user_id, template_id, claim_seq, source=1)
        if exists is True:
            logger.info("arq_claim_commit_already_visible", message_id=message_id)
            return {"status": "persisted", "message_id": message_id}
        if exists is None:
            logger.error(
                "arq_claim_existence_unknown_skip_rollback",
                message_id=message_id,
                user_id=user_id,
                template_id=template_id,
            )
            raise
        if int(ctx.get("job_try", 1)) >= MAX_TRIES:
            await _rollback_claim(ctx, template_id, user_id)
        raise

    logger.info(
        "arq_persist_user_coupon",
        message_id=message_id,
        user_id=user_id,
        template_id=template_id,
        claim_seq=claim_seq,
    )
    return {"status": "persisted", "message_id": message_id}


@idempotent(
    scene=IdempotentScene.MQ,
    key_builder=_message_key,
    redis_getter=_worker_redis,
    skip_return_value={"status": "skipped"},
    done_ttl=86400,
    processing_ttl=55,
)
async def persist_batch_push(
    ctx: dict[str, Any],
    *,
    message_id: str,
    task_id: int,
    template_id: int,
    shop_number: int,
    user_ids: list[int],
) -> dict[str, Any]:
    """Group rows by physical shard, bulk insert idempotently, and advance task progress."""
    router: ShardingRouter = ctx["router"]
    id_gen: SnowflakeGenerator = ctx["id_gen"]
    grouped: dict[tuple[int, int], list[int]] = defaultdict(list)
    for user_id in user_ids:
        target = router.route("t_user_coupon", user_id)
        grouped[(target.db_idx, target.table_idx)].append(user_id)

    inserted_total = 0
    for (db_idx, table_idx), shard_user_ids in sorted(grouped.items()):
        values: list[str] = []
        params: dict[str, Any] = {}
        for idx, user_id in enumerate(shard_user_ids):
            values.append(f"(:id_{idx}, :user_id_{idx}, :template_id, :shop_number, 1, 2)")
            params[f"id_{idx}"] = id_gen.next_id()
            params[f"user_id_{idx}"] = user_id
        params["template_id"] = template_id
        params["shop_number"] = shop_number
        async with router.session(db_idx) as session:
            result = await session.execute(
                text(
                    f"INSERT IGNORE INTO `t_user_coupon_{table_idx}` "
                    "(`id`, `user_id`, `template_id`, `shop_number`, `claim_seq`, `source`) "
                    f"VALUES {', '.join(values)}"
                ),
                params,
            )
            await session.commit()
            group_inserted = max(int(getattr(result, "rowcount", 0) or 0), 0)
            inserted_total += group_inserted
    await _increment_task_progress(
        router,
        task_id=task_id,
        batch_id=message_id,
        processed_rows=len(user_ids),
        inserted_rows=inserted_total,
    )

    logger.info(
        "arq_persist_batch_push",
        message_id=message_id,
        task_id=task_id,
        template_id=template_id,
        requested=len(user_ids),
        inserted=inserted_total,
    )
    return {"status": "persisted", "message_id": message_id, "count": inserted_total}


async def _coupon_exists(
    router: ShardingRouter,
    user_id: int,
    template_id: int,
    claim_seq: int,
    *,
    source: int,
) -> bool | None:
    target = router.route("t_user_coupon", user_id)
    try:
        async with router.session(target.db_idx) as session:
            result = await session.execute(
                text(
                    f"SELECT `id` FROM `{target.table_name}` "
                    "WHERE `user_id` = :user_id AND `template_id` = :template_id "
                    "AND `claim_seq` = :claim_seq AND `source` = :source LIMIT 1"
                ),
                {
                    "user_id": user_id,
                    "template_id": template_id,
                    "claim_seq": claim_seq,
                    "source": source,
                },
            )
            return result.scalar_one_or_none() is not None
    except Exception:
        logger.exception(
            "arq_claim_existence_check_failed", user_id=user_id, template_id=template_id
        )
        return None


async def _rollback_claim(ctx: dict[str, Any], template_id: int, user_id: int) -> None:
    redis_manager: RedisManager = ctx["redis_manager"]
    try:
        await redis_manager.get_script("rollback_coupon")(
            keys=[
                f"coupon:tpl:stock:{template_id}",
                f"coupon:tpl:users:{template_id}",
            ],
            args=[str(user_id)],
        )
    except Exception:
        logger.exception("arq_claim_rollback_failed", template_id=template_id, user_id=user_id)


async def _increment_task_progress(
    router: ShardingRouter,
    *,
    task_id: int,
    batch_id: str,
    processed_rows: int,
    inserted_rows: int,
) -> None:
    if processed_rows <= 0:
        return
    async with router.session(0) as session:
        marker = await session.execute(
            text(
                "INSERT IGNORE INTO `t_coupon_task_batch` "
                "(`task_id`, `batch_id`, `processed_rows`, `inserted_rows`) "
                "VALUES (:task_id, :batch_id, :processed_rows, :inserted_rows)"
            ),
            {
                "task_id": task_id,
                "batch_id": batch_id,
                "processed_rows": processed_rows,
                "inserted_rows": inserted_rows,
            },
        )
        if int(getattr(marker, "rowcount", 0) or 0) == 0:
            await session.commit()
            return
        await session.execute(
            text(
                "UPDATE `t_coupon_task` SET `processed_rows` = `processed_rows` + :processed, "
                "`persisted_rows` = `persisted_rows` + :inserted, "
                "`status` = CASE WHEN `enqueued_rows` > 0 "
                "AND `processed_rows` >= `enqueued_rows` THEN 'DONE' "
                "ELSE `status` END WHERE `id` = :task_id"
            ),
            {
                "task_id": task_id,
                "processed": processed_rows,
                "inserted": inserted_rows,
            },
        )
        await session.commit()


async def release_expired_locks(ctx: dict[str, Any]) -> dict[str, int]:
    """Release TCC locks older than 30 minutes across all eight user-coupon shards."""
    router: ShardingRouter = ctx["router"]
    templates: TemplateService = ctx["template_service"]
    released = 0
    for target in router.all_targets("t_user_coupon"):
        last_id = 0
        for _ in range(MAX_LOCK_BATCHES_PER_SHARD):
            async with router.session(target.db_idx) as session:
                result = await session.execute(
                    text(
                        f"SELECT `id`, `template_id`, `shop_number`, `order_id` "
                        f"FROM `{target.table_name}` WHERE `status` = 3 "
                        f"AND `locked_at` < NOW() - INTERVAL {LOCK_TIMEOUT_MINUTES} MINUTE "
                        "AND `id` > :last_id ORDER BY `id` ASC "
                        f"LIMIT {LOCK_BATCH_SIZE}"
                    ),
                    {"last_id": last_id},
                )
                rows = result.mappings().all()
                if not rows:
                    break
                for row in rows:
                    if row["order_id"] is None:
                        logger.error(
                            "release_expired_lock_order_missing",
                            coupon_id=int(row["id"]),
                        )
                        continue
                    rule = await templates.get_rule(
                        int(row["template_id"]), int(row["shop_number"])
                    )
                    if rule is None:
                        logger.error(
                            "release_expired_lock_template_missing",
                            coupon_id=int(row["id"]),
                            template_id=int(row["template_id"]),
                        )
                        continue
                    next_status = 0 if int(time.time()) <= rule.valid_end_ts else 2
                    update = await session.execute(
                        text(
                            f"UPDATE `{target.table_name}` SET `status` = :next_status, "
                            "`order_id` = NULL, `locked_at` = NULL "
                            "WHERE `id` = :coupon_id AND `status` = 3 "
                            "AND `order_id` = :order_id"
                        ),
                        {
                            "coupon_id": int(row["id"]),
                            "order_id": int(row["order_id"]),
                            "next_status": next_status,
                        },
                    )
                    released += max(int(getattr(update, "rowcount", 0) or 0), 0)
                await session.commit()
                last_id = int(rows[-1]["id"])
            if len(rows) < LOCK_BATCH_SIZE:
                break
    logger.info("release_expired_locks_completed", released=released)
    return {"released": released}


async def startup(ctx: dict[str, Any]) -> None:
    configure_logging()
    settings = get_settings()
    router = ShardingRouter(settings)
    redis_manager = RedisManager(settings)
    await redis_manager.load_lua_scripts()
    id_gen = SnowflakeGenerator(
        datacenter_id=settings.snowflake_datacenter_id,
        worker_id=settings.snowflake_worker_id,
    )
    ctx["router"] = router
    ctx["redis_manager"] = redis_manager
    ctx["id_gen"] = id_gen
    ctx["template_service"] = TemplateService(router, redis_manager, id_gen)
    logger.info(
        "arq_worker_started", redis_host=settings.redis_host, redis_port=settings.redis_port
    )


async def shutdown(ctx: dict[str, Any]) -> None:
    router: ShardingRouter | None = ctx.get("router")
    redis_manager: RedisManager | None = ctx.get("redis_manager")
    if router is not None:
        await router.close()
    if redis_manager is not None:
        await redis_manager.close()
    logger.info("arq_worker_stopped")


class WorkerSettings:
    """ARQ WorkerSettings read by `uv run arq app.worker.arq_worker.WorkerSettings`."""

    functions = [persist_user_coupon, persist_batch_push]
    on_startup = startup
    on_shutdown = shutdown
    max_tries = MAX_TRIES
    job_timeout = 60
    max_jobs = 20
    cron_jobs = [
        cron(
            release_expired_locks,
            name="release_expired_locks",
            minute={0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55},
            second=0,
            timeout=120,
            max_tries=1,
        )
    ]

    @staticmethod
    def _build_redis_settings() -> RedisSettings:
        return build_redis_settings(get_settings())

    redis_settings = _build_redis_settings()
