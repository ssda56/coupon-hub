"""ARQ worker entrypoint for idempotent async DB persistence (claims & Excel batch pushes)."""

from typing import Any

from arq.connections import RedisSettings

from app.core.config import get_settings
from app.core.logging import configure_logging, get_logger
from app.core.redis_client import RedisManager
from app.core.sharding import ShardingRouter

logger = get_logger(__name__)


async def persist_user_coupon(
    ctx: dict[str, Any],
    *,
    message_id: str,
    user_id: int,
    template_id: int,
    shop_number: int,
    claim_seq: int,
) -> dict[str, Any]:
    """Persist a Lua-approved user coupon claim into sharded `t_user_coupon_{0..3}`.

    TODO(phase-3): Wrap with `@idempotent(scene=IdempotentScene.MQ, ...)` and execute
        `INSERT IGNORE INTO t_user_coupon_{table_idx} ...` via `ctx['router']`.
    """
    logger.info(
        "arq_persist_user_coupon_skeleton",
        message_id=message_id,
        user_id=user_id,
        template_id=template_id,
        shop_number=shop_number,
        claim_seq=claim_seq,
    )
    return {"status": "stub", "message_id": message_id}


async def persist_batch_push(
    ctx: dict[str, Any],
    *,
    message_id: str,
    task_id: int,
    template_id: int,
    user_ids: list[int],
) -> dict[str, Any]:
    """Group `user_ids` by target `(db_idx, table_idx)` shard and batch-insert user coupons.

    TODO(phase-3): Wrap with `@idempotent(scene=IdempotentScene.MQ, ...)`, group by shard,
        batch insert with `INSERT IGNORE`, and increment `t_coupon_task.persisted_rows`.
    """
    logger.info(
        "arq_persist_batch_push_skeleton",
        message_id=message_id,
        task_id=task_id,
        template_id=template_id,
        batch_size=len(user_ids),
    )
    return {"status": "stub", "message_id": message_id, "count": len(user_ids)}


async def startup(ctx: dict[str, Any]) -> None:
    configure_logging()
    settings = get_settings()
    router = ShardingRouter(settings)
    redis_manager = RedisManager(settings)
    await redis_manager.load_lua_scripts()
    ctx["router"] = router
    ctx["redis_manager"] = redis_manager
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
    max_tries = 3
    job_timeout = 60

    @staticmethod
    def _build_redis_settings() -> RedisSettings:
        s = get_settings()
        return RedisSettings(
            host=s.redis_host,
            port=s.redis_port,
            database=s.redis_db,
            password=s.redis_password or None,
        )

    redis_settings = _build_redis_settings()
