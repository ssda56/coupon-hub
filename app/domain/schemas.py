"""Pydantic v2 domain schemas for coupon templates, claims, and batch tasks."""

from datetime import datetime
from decimal import Decimal
from enum import IntEnum

from pydantic import BaseModel, Field


class CouponType(IntEnum):
    """Supported coupon discount types."""

    INSTANT_DISCOUNT = 1  # 立减券
    THRESHOLD_DISCOUNT = 2  # 满减券
    PERCENT_DISCOUNT = 3  # 折扣券


class TemplateCreateRequest(BaseModel):
    """Merchant request payload for creating a coupon template."""

    name: str = Field(default="", max_length=128)
    shop_number: int = Field(default=0)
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

    template_id: int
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

    task_id: int
    template_id: int
    status: str
    total_rows: int = 0
    enqueued_rows: int = 0
    persisted_rows: int = 0
    peak_rss_mb: float = 0.0
