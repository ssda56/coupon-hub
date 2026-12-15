"""Pydantic v2 data transfer objects for the coupon SDK."""

from __future__ import annotations

from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict


class _CouponModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="ignore")


class AvailableCoupon(_CouponModel):
    """One coupon available for a preview request."""

    coupon_id: str
    template_id: str
    shop_number: str
    discount_amount: Decimal
    payable_amount: Decimal


class PreviewRequest(_CouponModel):
    """Request body for ``POST /api/v1/coupons/preview``."""

    user_id: str
    shop_number: str
    order_amount: Decimal


class PreviewResponse(_CouponModel):
    """Response body for ``POST /api/v1/coupons/preview``."""

    available_coupons: list[AvailableCoupon]
    best_coupon_id: str | None = None
    payable_amount: Decimal


class LockRequest(_CouponModel):
    """Request body for ``POST /api/v1/coupons/lock``."""

    user_id: str
    coupon_id: str
    order_id: str
    order_amount: Decimal


class LockResponse(_CouponModel):
    """Response body for ``POST /api/v1/coupons/lock``."""

    coupon_id: str
    order_id: str
    status: Literal["LOCKED"]


class RedeemRequest(_CouponModel):
    """Request body for ``POST /api/v1/coupons/redeem``."""

    user_id: str
    coupon_id: str
    order_id: str


class RedeemResponse(_CouponModel):
    """Response body for ``POST /api/v1/coupons/redeem``."""

    coupon_id: str
    order_id: str
    status: Literal["USED"]


class ReleaseRequest(_CouponModel):
    """Request body for ``POST /api/v1/coupons/release``."""

    user_id: str
    coupon_id: str
    order_id: str


class ReleaseResponse(_CouponModel):
    """Response body for ``POST /api/v1/coupons/release``."""

    coupon_id: str
    order_id: str
    status: Literal["UNUSED", "EXPIRED"]


# Friendly aliases for callers that prefer an explicit coupon-preview name.
CouponPreviewItem = AvailableCoupon
CouponPreviewResponse = PreviewResponse
CouponLockResponse = LockResponse
CouponRedeemResponse = RedeemResponse
CouponReleaseResponse = ReleaseResponse

__all__ = [
    "AvailableCoupon",
    "CouponLockResponse",
    "CouponPreviewItem",
    "CouponPreviewResponse",
    "CouponReleaseResponse",
    "CouponRedeemResponse",
    "LockRequest",
    "LockResponse",
    "PreviewRequest",
    "PreviewResponse",
    "RedeemRequest",
    "RedeemResponse",
    "ReleaseRequest",
    "ReleaseResponse",
]
