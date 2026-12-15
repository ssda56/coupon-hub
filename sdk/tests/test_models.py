"""DTO contract tests for the pure Pydantic v2 models."""

from __future__ import annotations

from decimal import Decimal

import pytest
from coupon_sdk.models import (
    AvailableCoupon,
    LockResponse,
    PreviewResponse,
    ReleaseResponse,
)
from pydantic import ValidationError


def test_preview_response_uses_decimal_amounts_and_string_ids() -> None:
    response = PreviewResponse.model_validate(
        {
            "available_coupons": [
                {
                    "coupon_id": "2100000000000000001",
                    "template_id": "2100000000000000002",
                    "shop_number": "S-01",
                    "discount_amount": "10.00",
                    "payable_amount": "89.50",
                }
            ],
            "best_coupon_id": "2100000000000000001",
            "payable_amount": "89.50",
        }
    )
    item = response.available_coupons[0]
    assert isinstance(item, AvailableCoupon)
    assert item.coupon_id == "2100000000000000001"
    assert isinstance(item.discount_amount, Decimal)
    assert item.discount_amount == Decimal("10.00")
    assert isinstance(response.payable_amount, Decimal)
    assert response.model_dump(mode="json")["payable_amount"] == "89.50"


def test_best_coupon_id_accepts_null() -> None:
    response = PreviewResponse.model_validate(
        {"available_coupons": [], "best_coupon_id": None, "payable_amount": "10.00"}
    )
    assert response.best_coupon_id is None
    assert response.available_coupons == []


def test_status_literals_accept_only_contract_values() -> None:
    locked = LockResponse.model_validate({"coupon_id": "c", "order_id": "o", "status": "LOCKED"})
    assert locked.status == "LOCKED"
    release = ReleaseResponse.model_validate(
        {"coupon_id": "c", "order_id": "o", "status": "EXPIRED"}
    )
    assert release.status == "EXPIRED"
    with pytest.raises(ValidationError):
        ReleaseResponse.model_validate({"coupon_id": "c", "order_id": "o", "status": "LOCKED"})
    with pytest.raises(ValidationError):
        LockResponse.model_validate({"coupon_id": "c", "order_id": "o", "status": "USED"})


def test_dto_models_are_frozen_and_reject_non_string_ids() -> None:
    locked = LockResponse.model_validate({"coupon_id": "c", "order_id": "o", "status": "LOCKED"})
    with pytest.raises(ValidationError):
        locked.coupon_id = "other"
    with pytest.raises(ValidationError):
        LockResponse.model_validate({"coupon_id": 123, "order_id": "o", "status": "LOCKED"})
