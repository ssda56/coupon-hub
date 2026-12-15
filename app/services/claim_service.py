"""High-concurrency coupon claim service (Redis Lua atomic deduction + ARQ async persistence)."""

import time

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


class ClaimPersistenceError(RuntimeError):
    """Raised when an atomically approved claim cannot be scheduled safely."""


class ClaimService:
    """Handles atomic coupon claims via Redis Lua and schedules async DB persistence via ARQ."""

    def __init__(self, router: ShardingRouter, redis_manager: RedisManager) -> None:
        self._router = router
        self._redis = redis_manager

    async def claim(self, req: ClaimCouponRequest) -> ClaimCouponResponse:
        """Run the atomic Lua claim and schedule exactly one deterministic persistence job."""
        meta_key = f"coupon:tpl:meta:{req.template_id}"
        stock_key = f"coupon:tpl:stock:{req.template_id}"
        users_key = f"coupon:tpl:users:{req.template_id}"
        claim_script = self._redis.get_script("claim_coupon")
        result = await claim_script(
            keys=[meta_key, stock_key, users_key],
            args=[str(req.user_id), str(int(time.time()))],
        )
        code, claim_seq, remaining_stock = (int(value) for value in result)
        if code != 0:
            return ClaimCouponResponse(
                code=code,
                status=CLAIM_STATUS_MAP[code],
                claim_seq=claim_seq or None,
                remaining_stock=remaining_stock,
            )

        message_id = f"claim:{req.template_id}:{req.user_id}:{claim_seq}"
        try:
            shop_number_value = await self._redis.client.hget(meta_key, "shop_number")  # type: ignore[misc]
            if shop_number_value is None:
                raise ClaimPersistenceError("template metadata is missing shop_number")
            await self._redis.enqueue_job(
                "persist_user_coupon",
                job_id=message_id,
                message_id=message_id,
                user_id=req.user_id,
                template_id=req.template_id,
                shop_number=int(shop_number_value),
                claim_seq=claim_seq,
            )
        except Exception as exc:
            await self._rollback(req.template_id, req.user_id)
            raise ClaimPersistenceError(
                f"failed to enqueue persistence for claim {message_id}"
            ) from exc

        logger.info(
            "coupon_claimed",
            user_id=req.user_id,
            template_id=req.template_id,
            claim_seq=claim_seq,
            remaining_stock=remaining_stock,
            message_id=message_id,
        )
        return ClaimCouponResponse(
            code=0,
            status="OK",
            claim_seq=claim_seq,
            remaining_stock=remaining_stock,
            message_id=message_id,
        )

    async def _rollback(self, template_id: int, user_id: int) -> None:
        rollback_script = self._redis.get_script("rollback_coupon")
        try:
            await rollback_script(
                keys=[
                    f"coupon:tpl:stock:{template_id}",
                    f"coupon:tpl:users:{template_id}",
                ],
                args=[str(user_id)],
            )
        except Exception:
            logger.exception("claim_rollback_failed", template_id=template_id, user_id=user_id)
