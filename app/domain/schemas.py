"""Pydantic v2 domain schemas for coupon templates, claims, and batch tasks."""

from datetime import datetime
from decimal import Decimal
from enum import IntEnum
from typing import Annotated, Literal

from pydantic import BaseModel, Field

POSITIVE_ID_PATTERN = r"^[1-9][0-9]*$"
PositiveId = Annotated[str, Field(pattern=POSITIVE_ID_PATTERN)]


class CouponType(IntEnum):
    """Supported coupon discount types."""

    INSTANT_DISCOUNT = 1  # 立减券
    THRESHOLD_DISCOUNT = 2  # 满减券
    PERCENT_DISCOUNT = 3  # 折扣券


class TemplateCreateRequest(BaseModel):
    """Merchant request payload for creating a coupon template."""

    name: str = Field(default="", max_length=128)
    shop_number: int = Field(default=0, description="商家编号，0 表示平台通用券")
    coupon_type: CouponType = CouponType.THRESHOLD_DISCOUNT
    threshold_amount: Decimal = Field(default=Decimal("0.00"))
    discount_amount: Decimal = Field(default=Decimal("0.00"))
    discount_rate: Decimal | None = None
    stock: int = Field(default=0)
    limit_per_user: int = Field(default=1)
    valid_start_time: datetime
    valid_end_time: datetime


class ValidationStepResult(BaseModel):
    """Single node execution trace in the validation chain (for dashboard visualization)."""

    handler: str
    order: int
    passed: bool
    message: str = "OK"


class TemplateCreateResponse(BaseModel):
    """Response returned after coupon template creation."""

    template_id: str
    shop_number: int
    shard_db: str
    shard_table: str
    validation_trace: list[ValidationStepResult]


class ClaimCouponRequest(BaseModel):
    """User request payload for claiming a coupon."""

    user_id: int = Field(..., ge=1)
    template_id: int = Field(..., ge=1)


class ClaimCouponResponse(BaseModel):
    """Result of an atomic Redis Lua claim attempt."""

    code: int
    status: str
    claim_seq: int | None = None
    remaining_stock: int | None = None
    message_id: str | None = None


class BatchPushTaskStatus(BaseModel):
    """Status snapshot for a streaming Excel push task."""

    task_id: str
    template_id: str
    status: str
    total_rows: int = 0
    enqueued_rows: int = 0
    processed_rows: int = 0
    persisted_rows: int = 0
    peak_rss_mb: float = 0.0


class CouponPreviewRequest(BaseModel):
    user_id: PositiveId
    shop_number: PositiveId
    order_amount: Decimal = Field(..., gt=0)


class CouponLockRequest(BaseModel):
    user_id: PositiveId
    coupon_id: PositiveId
    order_id: PositiveId
    order_amount: Decimal = Field(..., gt=0)


class CouponActionRequest(BaseModel):
    user_id: PositiveId
    coupon_id: PositiveId
    order_id: PositiveId


class CouponPreviewItem(BaseModel):
    coupon_id: str
    template_id: str
    shop_number: str
    discount_amount: Decimal
    payable_amount: Decimal


class CouponPreviewResponse(BaseModel):
    available_coupons: list[CouponPreviewItem]
    best_coupon_id: str | None
    payable_amount: Decimal


class CouponActionResponse(BaseModel):
    coupon_id: str
    order_id: str
    status: str


class CenterConfigResponse(BaseModel):
    shop_public_url: str | None


ClaimState = Literal[
    "AVAILABLE",
    "UPCOMING",
    "SOLD_OUT",
    "LIMIT_REACHED",
    "ENDED",
    "DISABLED",
]
UserCouponStatus = Literal["UNUSED", "USED", "EXPIRED", "LOCKED"]


class TemplateSummaryResponse(BaseModel):
    template_id: str
    shop_number: str
    name: str
    coupon_type: CouponType
    threshold_amount: Decimal
    discount_amount: Decimal
    discount_rate: Decimal | None
    total_stock: int
    remaining_stock: int
    limit_per_user: int
    claimed_count: int
    valid_start_time: datetime
    valid_end_time: datetime
    status: int
    claim_state: ClaimState


class UserCouponItemResponse(BaseModel):
    coupon_id: str
    template_id: str
    shop_number: str
    order_id: str
    name: str
    coupon_type: CouponType
    threshold_amount: Decimal
    discount_amount: Decimal
    discount_rate: Decimal | None
    status: UserCouponStatus
    valid_start_time: datetime
    valid_end_time: datetime
    claimed_at: datetime
