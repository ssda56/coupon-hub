"""HTTP contract tests for redemption endpoints."""

from decimal import Decimal
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.domain.schemas import CouponPreviewResponse
from app.main import create_app
from app.services.redemption_service import CouponConflictError


class FakeRedemptionService:
    async def preview(self, _req: Any) -> CouponPreviewResponse:
        return CouponPreviewResponse(
            available_coupons=[],
            best_coupon_id="9007199254740993",
            payable_amount=Decimal("99.50"),
        )

    async def lock(self, _req: Any) -> Any:
        raise CouponConflictError("locked by another order")

    async def redeem(self, _req: Any) -> Any:
        raise CouponConflictError("not locked by this order")

    async def release(self, _req: Any) -> Any:
        raise CouponConflictError("not locked by this order")


def _client() -> TestClient:
    app = create_app()
    app.state.redemption_service = FakeRedemptionService()
    return TestClient(app)


@pytest.mark.parametrize(
    ("path", "payload"),
    [
        (
            "/api/v1/coupons/preview",
            {"user_id": "abc", "shop_number": "10001", "order_amount": "99.50"},
        ),
        (
            "/api/v1/coupons/lock",
            {
                "user_id": "101",
                "coupon_id": "0",
                "order_id": "1",
                "order_amount": "99.50",
            },
        ),
        (
            "/api/v1/coupons/redeem",
            {"user_id": "101", "coupon_id": "9007199254740993", "order_id": "1.5"},
        ),
        (
            "/api/v1/coupons/release",
            {"user_id": "101", "coupon_id": "9007199254740993", "order_id": "-1"},
        ),
    ],
)
def test_invalid_redemption_ids_return_422(path: str, payload: dict[str, str]) -> None:
    response = _client().post(path, json=payload)

    assert response.status_code == 422


@pytest.mark.parametrize(
    "path", ["/api/v1/coupons/lock", "/api/v1/coupons/redeem", "/api/v1/coupons/release"]
)
def test_redemption_conflicts_map_to_409(path: str) -> None:
    payload = {
        "user_id": "101",
        "coupon_id": "9007199254740993",
        "order_id": "9007199254741093",
    }
    if path.endswith("lock"):
        payload["order_amount"] = "99.50"

    response = _client().post(path, json=payload)

    assert response.status_code == 409


def test_preview_serializes_large_ids_as_strings() -> None:
    response = _client().post(
        "/api/v1/coupons/preview",
        json={"user_id": "101", "shop_number": "10001", "order_amount": "99.50"},
    )

    assert response.status_code == 200
    assert response.json()["best_coupon_id"] == "9007199254740993"
