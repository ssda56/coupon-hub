"""Coupon template creation service (ValidationChain + @idempotent + Sharding + Redis warmup)."""

from app.core.logging import get_logger
from app.core.redis_client import RedisManager
from app.core.sharding import ShardingRouter
from app.core.snowflake import SnowflakeGenerator
from app.domain.schemas import TemplateCreateRequest, TemplateCreateResponse
from app.domain.validation_chain import TemplateValidationChain

logger = get_logger(__name__)


class TemplateService:
    """Coordinates template validation, sharded MySQL persistence, and Redis cache warmup."""

    def __init__(
        self,
        router: ShardingRouter,
        redis_manager: RedisManager,
        id_gen: SnowflakeGenerator,
        chain: TemplateValidationChain | None = None,
    ) -> None:
        self._router = router
        self._redis = redis_manager
        self._id_gen = id_gen
        self._chain = chain or TemplateValidationChain()

    async def create_template(
        self,
        req: TemplateCreateRequest,
        idempotency_key: str | None = None,
    ) -> TemplateCreateResponse:
        """Validate, persist into sharded `t_coupon_template_{0..3}`, and warm Redis keys.

        TODO(phase-2): Wire `@idempotent(scene=IdempotentScene.API, ...)` and SQLAlchemy INSERT +
            Redis pipeline warmup (`coupon:tpl:meta:*`, `coupon:tpl:stock:*`).
        """
        trace = self._chain.execute(req)
        template_id = self._id_gen.next_id()
        target = self._router.route("t_coupon_template", req.shop_number)
        logger.info(
            "template_create_skeleton",
            template_id=template_id,
            shop_number=req.shop_number,
            shard_db=target.db_name,
            shard_table=target.table_name,
            idempotency_key=idempotency_key,
        )
        return TemplateCreateResponse(
            template_id=template_id,
            shop_number=req.shop_number,
            shard_db=target.db_name,
            shard_table=target.table_name,
            validation_trace=trace,
        )
