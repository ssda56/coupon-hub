"""HTTP contract tests for the user coupon center APIs and pages."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

from app.core.config import Settings
from app.domain.schemas import CouponType, TemplateSummaryResponse, UserCouponItemResponse
from app.main import create_app


class FakeTemplateService:
    def __init__(self) -> None:
        self.calls: list[tuple[int | None, int | None, bool]] = []

    async def list_templates(
        self,
        shop_number: int | None = None,
        user_id: int | None = None,
        active_only: bool = True,
    ) -> list[TemplateSummaryResponse]:
        self.calls.append((shop_number, user_id, active_only))
        return [
            TemplateSummaryResponse(
                template_id="9007199254740993",
                shop_number="10001",
                name="满100减20",
                coupon_type=CouponType.THRESHOLD_DISCOUNT,
                threshold_amount=Decimal("100.00"),
                discount_amount=Decimal("20.00"),
                discount_rate=None,
                total_stock=100,
                remaining_stock=80,
                limit_per_user=2,
                claimed_count=1,
                valid_start_time=datetime(2026, 1, 1, tzinfo=UTC),
                valid_end_time=datetime(2027, 1, 1, tzinfo=UTC),
                status=1,
                claim_state="AVAILABLE",
            )
        ]


class FakeRedemptionService:
    def __init__(self) -> None:
        self.calls: list[tuple[int, int | None]] = []

    async def list_user_coupons(
        self, user_id: int, shop_number: int | None = None
    ) -> list[UserCouponItemResponse]:
        self.calls.append((user_id, shop_number))
        return [
            UserCouponItemResponse(
                coupon_id="9007199254741093",
                template_id="9007199254740993",
                shop_number="10001",
                order_id="",
                name="满100减20",
                coupon_type=CouponType.THRESHOLD_DISCOUNT,
                threshold_amount=Decimal("100.00"),
                discount_amount=Decimal("20.00"),
                discount_rate=None,
                status="UNUSED",
                valid_start_time=datetime(2026, 1, 1, tzinfo=UTC),
                valid_end_time=datetime(2027, 1, 1, tzinfo=UTC),
                claimed_at=datetime(2026, 1, 1, tzinfo=UTC),
            )
        ]


def _client() -> TestClient:
    app = create_app()
    app.state.settings = Settings(shop_public_url="http://127.0.0.1:8002/")
    app.state.template_service = FakeTemplateService()
    app.state.redemption_service = FakeRedemptionService()
    return TestClient(app)


def test_center_config_returns_normalized_shop_url() -> None:
    response = _client().get("/api/v1/center/config")

    assert response.status_code == 200
    assert response.json() == {"shop_public_url": "http://127.0.0.1:8002"}


def test_templates_endpoint_passes_string_ids_as_ints_and_returns_string_ids() -> None:
    client = _client()
    response = client.get(
        "/api/v1/templates",
        params={"shop_number": "10001", "user_id": "101", "active_only": "false"},
    )

    assert response.status_code == 200
    assert client.app.state.template_service.calls == [(10001, 101, False)]  # type: ignore[attr-defined]
    assert response.json()[0]["template_id"] == "9007199254740993"
    assert response.json()[0]["shop_number"] == "10001"


def test_user_coupons_endpoint_uses_positive_path_and_query_ids() -> None:
    client = _client()
    response = client.get("/api/v1/users/101/coupons", params={"shop_number": "10001"})

    assert response.status_code == 200
    assert client.app.state.redemption_service.calls == [(101, 10001)]  # type: ignore[attr-defined]
    assert response.json()[0]["coupon_id"] == "9007199254741093"


@pytest.mark.parametrize(
    "path",
    [
        "/api/v1/templates?shop_number=abc",
        "/api/v1/templates?user_id=0",
        "/api/v1/users/abc/coupons",
        "/api/v1/users/101/coupons?shop_number=-1",
    ],
)
def test_center_apis_reject_invalid_ids(path: str) -> None:
    assert _client().get(path).status_code == 422


def test_center_page_and_dashboard_page_are_both_available() -> None:
    client = _client()
    center = client.get("/center")
    dashboard = client.get("/")

    assert center.status_code == 200
    assert "领券中心" in center.text
    assert "innerHTML" not in center.text
    assert dashboard.status_code == 200
    assert "可视化演示台" in dashboard.text
    assert "href='/center'" in dashboard.text
