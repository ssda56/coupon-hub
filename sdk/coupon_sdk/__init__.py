"""Independent async client SDK for the coupon-hub coupon API."""

from .client import (
    AsyncCouponClient,
    build_idempotency_key,
    compute_idempotency_key,
    make_idempotency_key,
)
from .exceptions import CouponConflictError, CouponServiceError, CouponUnavailableError
from .models import (
    AvailableCoupon,
    CouponLockResponse,
    CouponPreviewItem,
    CouponPreviewResponse,
    CouponRedeemResponse,
    CouponReleaseResponse,
    LockRequest,
    LockResponse,
    PreviewRequest,
    PreviewResponse,
    RedeemRequest,
    RedeemResponse,
    ReleaseRequest,
    ReleaseResponse,
)

__version__ = "0.1.0"

__all__ = [
    "AsyncCouponClient",
    "AvailableCoupon",
    "CouponConflictError",
    "CouponLockResponse",
    "CouponPreviewItem",
    "CouponPreviewResponse",
    "CouponReleaseResponse",
    "CouponRedeemResponse",
    "CouponServiceError",
    "CouponUnavailableError",
    "LockRequest",
    "LockResponse",
    "PreviewRequest",
    "PreviewResponse",
    "RedeemRequest",
    "RedeemResponse",
    "ReleaseRequest",
    "ReleaseResponse",
    "build_idempotency_key",
    "compute_idempotency_key",
    "make_idempotency_key",
]
