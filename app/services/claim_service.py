"""High-concurrency coupon claim service (Redis Lua atomic deduction + ARQ async persistence)."""

from app.core.logging import get_logger
from app.core.redis_client import RedisManager
from app.core.sharding import ShardingRouter
from app.domain.schemas import ClaimCouponRequest, ClaimCouponResponse

logger = get_logger(__name__)

CLAIM_STATUS_MAP = {
    0: "OK",
    1: "TEMPLATE_NOT_FOUND",
    2: "NOT_IN_VALID_WINDOW",
    3: "SOLD_OUT",
    4: "LIMIT_EXCEEDED",
}


class ClaimService:
    """Handles atomic coupon claims via Redis Lua and schedules async DB persistence via ARQ."""

    def __init__(self, router: ShardingRouter, redis_manager: RedisManager) -> None:
        self._router = router
        self._redis = redis_manager

    async def claim(self, req: ClaimCouponRequest) -> ClaimCouponResponse:
        """Execute `claim_coupon.lua` atomically and enqueue ARQ persistence job on success.

        TODO(phase-3): Invoke preloaded `claim_coupon` Lua script and enqueue ARQ job
            `persist_user_coupon` with deterministic `message_id`.
        """
        logger.info("claim_skeleton", user_id=req.user_id, template_id=req.template_id)
        raise NotImplementedError("ClaimService.claim() will be implemented in Phase 3")
