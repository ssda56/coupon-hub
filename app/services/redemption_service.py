"""TCC-style coupon redemption state machine."""

from datetime import UTC, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from sqlalchemy import text

from app.core.logging import get_logger
from app.core.sharding import ShardingRouter
from app.domain.schemas import (
    CouponActionRequest,
    CouponActionResponse,
    CouponLockRequest,
    CouponPreviewItem,
    CouponPreviewRequest,
    CouponPreviewResponse,
    UserCouponItemResponse,
    UserCouponStatus,
)
from app.services.template_service import TemplateRule, TemplateService

logger = get_logger(__name__)
CENT = Decimal("0.01")
MYSQL_TZ = timezone(timedelta(hours=8))


class CouponConflictError(RuntimeError):
    """Raised when a coupon transition is not valid for the requested order."""


class RedemptionService:
    """Implements preview, lock (try), redeem (confirm), and release (cancel)."""

    def __init__(self, router: ShardingRouter, template_service: TemplateService) -> None:
        self._router = router
        self._templates = template_service

    async def preview(self, req: CouponPreviewRequest) -> CouponPreviewResponse:
        user_id = int(req.user_id)
        shop_number = int(req.shop_number)
        order_amount = _money(req.order_amount)
        now_ts = int(datetime.now(tz=UTC).timestamp())
        target = self._router.route("t_user_coupon", user_id)
        async with self._router.session(target.db_idx) as session:
            result = await session.execute(
                text(
                    f"SELECT `id`, `template_id`, `shop_number`, `status` "
                    f"FROM `{target.table_name}` WHERE `user_id` = :user_id AND `status` = 0"
                ),
                {"user_id": user_id},
            )
            rows = result.mappings().all()

        available: list[CouponPreviewItem] = []
        for row in rows:
            coupon_shop_number = int(row["shop_number"])
            if coupon_shop_number not in (0, shop_number):
                continue
            rule = await self._templates.get_rule(int(row["template_id"]), coupon_shop_number)
            if rule is None:
                continue
            try:
                self._ensure_rule(rule, order_amount, now_ts)
            except CouponConflictError:
                continue
            discount = _discount(rule, order_amount)
            available.append(
                CouponPreviewItem(
                    coupon_id=str(row["id"]),
                    template_id=str(row["template_id"]),
                    shop_number=str(row["shop_number"]),
                    discount_amount=discount,
                    payable_amount=_money(order_amount - discount),
                )
            )
        available.sort(key=lambda item: (-item.discount_amount, int(item.coupon_id)))
        best = available[0] if available else None
        return CouponPreviewResponse(
            available_coupons=available,
            best_coupon_id=best.coupon_id if best else None,
            payable_amount=best.payable_amount if best else order_amount,
        )

    async def list_user_coupons(
        self, user_id: int, shop_number: int | None = None
    ) -> list[UserCouponItemResponse]:
        """List one user's coupons from a single shard with template rules attached."""
        target = self._router.route("t_user_coupon", user_id)
        filters = ["`user_id` = :user_id"]
        params: dict[str, Any] = {"user_id": user_id}
        if shop_number is not None:
            if shop_number == 0:
                filters.append("`shop_number` = :shop_number")
            else:
                filters.append("`shop_number` IN (0, :shop_number)")
            params["shop_number"] = shop_number
        async with self._router.session(target.db_idx) as session:
            result = await session.execute(
                text(
                    f"SELECT `id`, `template_id`, `shop_number`, `status`, `order_id`, "
                    "`claimed_at` "
                    f"FROM `{target.table_name}` WHERE {' AND '.join(filters)} ORDER BY `id` DESC"
                ),
                params,
            )
            rows = result.mappings().all()

        now_ts = int(datetime.now(tz=UTC).timestamp())
        status_labels: dict[int, UserCouponStatus] = {
            0: "UNUSED",
            1: "USED",
            2: "EXPIRED",
            3: "LOCKED",
        }
        coupons: list[UserCouponItemResponse] = []
        for row in rows:
            rule = await self._templates.get_rule(int(row["template_id"]), int(row["shop_number"]))
            if rule is None:
                logger.warning(
                    "user_coupon_template_missing",
                    coupon_id=int(row["id"]),
                    template_id=int(row["template_id"]),
                )
                continue
            status = status_labels[int(row["status"])]
            if int(row["status"]) == 0 and now_ts > rule.valid_end_ts:
                status = "EXPIRED"
            coupons.append(
                UserCouponItemResponse(
                    coupon_id=str(row["id"]),
                    template_id=str(row["template_id"]),
                    shop_number=str(row["shop_number"]),
                    order_id=str(row["order_id"]) if row["order_id"] is not None else "",
                    name=rule.name,
                    coupon_type=rule.coupon_type,
                    threshold_amount=rule.threshold_amount,
                    discount_amount=rule.discount_amount,
                    discount_rate=rule.discount_rate,
                    status=status,
                    valid_start_time=datetime.fromtimestamp(rule.valid_start_ts, tz=UTC),
                    valid_end_time=datetime.fromtimestamp(rule.valid_end_ts, tz=UTC),
                    claimed_at=_mysql_datetime_with_tz(row["claimed_at"]),
                )
            )
        return coupons

    async def lock(self, req: CouponLockRequest) -> CouponActionResponse:
        user_id = int(req.user_id)
        coupon_id = int(req.coupon_id)
        order_id = int(req.order_id)
        order_amount = _money(req.order_amount)
        row = await self._fetch_coupon(user_id, coupon_id)
        if int(row["status"]) == 3 and _optional_int(row["order_id"]) == order_id:
            return _action_response(row)
        if int(row["status"]) != 0:
            raise CouponConflictError("coupon is not unlocked")
        rule = await self._require_rule(row)
        self._ensure_rule(rule, order_amount, int(datetime.now(tz=UTC).timestamp()))
        target = self._router.route("t_user_coupon", user_id)
        async with self._router.session(target.db_idx) as session:
            result = await session.execute(
                text(
                    f"UPDATE `{target.table_name}` SET `status` = 3, `order_id` = :order_id, "
                    "`locked_at` = NOW() WHERE `id` = :coupon_id AND `user_id` = :user_id "
                    "AND `status` = 0"
                ),
                {"coupon_id": coupon_id, "user_id": user_id, "order_id": order_id},
            )
            await session.commit()
            changed = int(getattr(result, "rowcount", 0) or 0)
        if changed == 1:
            row = await self._fetch_coupon(user_id, coupon_id)
            return _action_response(row)
        row = await self._fetch_coupon(user_id, coupon_id)
        if int(row["status"]) == 3 and _optional_int(row["order_id"]) == order_id:
            return _action_response(row)
        raise CouponConflictError("coupon was locked or consumed by another order")

    async def redeem(self, req: CouponActionRequest) -> CouponActionResponse:
        user_id = int(req.user_id)
        coupon_id = int(req.coupon_id)
        order_id = int(req.order_id)
        row = await self._fetch_coupon(user_id, coupon_id)
        if int(row["status"]) == 1 and _optional_int(row["order_id"]) == order_id:
            return _action_response(row)
        if int(row["status"]) != 3 or _optional_int(row["order_id"]) != order_id:
            raise CouponConflictError("coupon is not locked by this order")
        target = self._router.route("t_user_coupon", user_id)
        async with self._router.session(target.db_idx) as session:
            result = await session.execute(
                text(
                    f"UPDATE `{target.table_name}` SET `status` = 1, `used_at` = NOW() "
                    "WHERE `id` = :coupon_id AND `user_id` = :user_id "
                    "AND `order_id` = :order_id AND `status` = 3"
                ),
                {"coupon_id": coupon_id, "user_id": user_id, "order_id": order_id},
            )
            await session.commit()
            changed = int(getattr(result, "rowcount", 0) or 0)
        if changed == 1:
            row = await self._fetch_coupon(user_id, coupon_id)
            return _action_response(row)
        row = await self._fetch_coupon(user_id, coupon_id)
        if int(row["status"]) == 1 and _optional_int(row["order_id"]) == order_id:
            return _action_response(row)
        raise CouponConflictError("coupon state changed before redeem")

    async def release(self, req: CouponActionRequest) -> CouponActionResponse:
        user_id = int(req.user_id)
        coupon_id = int(req.coupon_id)
        order_id = int(req.order_id)
        row = await self._fetch_coupon(user_id, coupon_id)
        if int(row["status"]) in (0, 2) and row["order_id"] is None:
            return _action_response(row, order_id)
        if int(row["status"]) != 3 or _optional_int(row["order_id"]) != order_id:
            raise CouponConflictError("coupon is not locked by this order")
        rule = await self._require_rule(row)
        now_ts = int(datetime.now(tz=UTC).timestamp())
        next_status = 0 if now_ts <= rule.valid_end_ts else 2
        target = self._router.route("t_user_coupon", user_id)
        async with self._router.session(target.db_idx) as session:
            result = await session.execute(
                text(
                    f"UPDATE `{target.table_name}` SET `status` = :next_status, "
                    "`order_id` = NULL, `locked_at` = NULL "
                    "WHERE `id` = :coupon_id AND `user_id` = :user_id "
                    "AND `order_id` = :order_id AND `status` = 3"
                ),
                {
                    "coupon_id": coupon_id,
                    "user_id": user_id,
                    "order_id": order_id,
                    "next_status": next_status,
                },
            )
            await session.commit()
            changed = int(getattr(result, "rowcount", 0) or 0)
        if changed == 1:
            row = await self._fetch_coupon(user_id, coupon_id)
            return _action_response(row, order_id)
        row = await self._fetch_coupon(user_id, coupon_id)
        if int(row["status"]) in (0, 2) and row["order_id"] is None:
            return _action_response(row, order_id)
        raise CouponConflictError("coupon state changed before release")

    async def _fetch_coupon(self, user_id: int, coupon_id: int) -> dict[str, Any]:
        target = self._router.route("t_user_coupon", user_id)
        async with self._router.session(target.db_idx) as session:
            result = await session.execute(
                text(
                    f"SELECT `id`, `user_id`, `template_id`, `shop_number`, `status`, "
                    f"`order_id`, `locked_at`, `used_at` FROM `{target.table_name}` "
                    "WHERE `id` = :coupon_id AND `user_id` = :user_id LIMIT 1"
                ),
                {"coupon_id": coupon_id, "user_id": user_id},
            )
            row = result.mappings().one_or_none()
        if row is None:
            raise CouponConflictError("coupon not found for user")
        return dict(row)

    async def _require_rule(self, row: dict[str, Any]) -> TemplateRule:
        rule = await self._templates.get_rule(int(row["template_id"]), int(row["shop_number"]))
        if rule is None:
            raise CouponConflictError("coupon template not found")
        return rule

    @staticmethod
    def _ensure_rule(rule: TemplateRule, order_amount: Decimal, now_ts: int) -> None:
        if rule.status != 1:
            raise CouponConflictError("coupon template is disabled")
        if now_ts < rule.valid_start_ts or now_ts > rule.valid_end_ts:
            raise CouponConflictError("coupon is outside its validity window")
        if rule.coupon_type.value == 2 and order_amount < rule.threshold_amount:
            raise CouponConflictError("order amount does not meet the coupon threshold")


def _discount(rule: TemplateRule, order_amount: Decimal) -> Decimal:
    if rule.coupon_type.value == 3:
        if rule.discount_rate is None:
            return Decimal("0.00")
        discount = order_amount * (Decimal("1") - rule.discount_rate)
    else:
        discount = rule.discount_amount
    return _money(min(max(discount, Decimal("0")), order_amount))


def _money(value: Decimal) -> Decimal:
    return value.quantize(CENT, rounding=ROUND_HALF_UP)


def _optional_int(value: Any) -> int | None:
    return int(value) if value is not None else None


def _mysql_datetime_with_tz(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=MYSQL_TZ)
    return value.astimezone(MYSQL_TZ)


def _action_response(
    row: dict[str, Any], fallback_order_id: int | None = None
) -> CouponActionResponse:
    status = {0: "UNUSED", 1: "USED", 2: "EXPIRED", 3: "LOCKED"}[int(row["status"])]
    order_id = _optional_int(row["order_id"]) or fallback_order_id
    return CouponActionResponse(
        coupon_id=str(row["id"]),
        order_id=str(order_id),
        status=status,
    )
