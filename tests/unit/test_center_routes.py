"""HTTP contract tests for the user coupon center APIs and pages."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.core.config import Settings
from app.domain.schemas import CouponType, TemplateSummaryResponse, UserCouponItemResponse
from app.domain.validation_chain import TemplateValidationChain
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


class FakeTemplateCreateService:
    async def create_template(self, req: Any, idempotency_key: str | None = None) -> Any:
        TemplateValidationChain().execute(req)
        raise AssertionError("template creation should be rejected before this point")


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
        "/api/v1/templates?shop_number=-1",
        "/api/v1/templates?user_id=0",
        "/api/v1/users/abc/coupons",
        "/api/v1/users/101/coupons?shop_number=-1",
    ],
)
def test_center_apis_reject_invalid_ids(path: str) -> None:
    assert _client().get(path).status_code == 422


def test_zero_shop_number_is_accepted_and_forwarded() -> None:
    client = _client()

    templates = client.get("/api/v1/templates", params={"shop_number": "0"})
    coupons = client.get("/api/v1/users/101/coupons", params={"shop_number": "0"})

    assert templates.status_code == 200
    assert coupons.status_code == 200
    assert client.app.state.template_service.calls == [(0, None, True)]  # type: ignore[attr-defined]
    assert client.app.state.redemption_service.calls == [(101, 0)]  # type: ignore[attr-defined]


def test_create_template_with_negative_shop_number_returns_422() -> None:
    app = create_app()
    app.state.template_service = FakeTemplateCreateService()
    now = datetime.now(tz=UTC)

    response = TestClient(app).post(
        "/api/v1/templates",
        json={
            "name": "平台通用满减券",
            "shop_number": -1,
            "coupon_type": 2,
            "threshold_amount": "100.00",
            "discount_amount": "20.00",
            "stock": 10,
            "limit_per_user": 1,
            "valid_start_time": now.isoformat(),
            "valid_end_time": (now + timedelta(days=1)).isoformat(),
        },
    )

    assert response.status_code == 422
    detail = response.json()["detail"]
    assert detail["failed_handler"] == "NotNullParamHandler"
    assert detail["message"] == "商家编号 shop_number 必须为非负整数，0 表示平台通用券"


def test_center_page_and_dashboard_page_are_both_available() -> None:
    client = _client()
    center = client.get("/center")
    dashboard = client.get("/")

    assert center.status_code == 200
    assert "领券中心" in center.text
    assert "innerHTML" not in center.text
    assert "全平台通用" in center.text
    assert "输入店铺号（0 为平台通用）" in center.text
    assert dashboard.status_code == 200
    assert "可视化演示台" in dashboard.text
    assert "href='/center'" in dashboard.text
    assert "innerHTML" not in dashboard.text
    assert "0 = 全平台通用券" in dashboard.text
    assert "min='0'" in dashboard.text


def test_center_page_disables_cache_and_keeps_guest_browsing() -> None:
    client = _client()
    center = client.get("/center")

    assert center.status_code == 200
    assert center.headers["cache-control"] == "no-cache"
    assert "innerHTML" not in center.text
    assert (
        'name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0,'
        ' user-scalable=no, viewport-fit=cover"'
    ) in center.text
    assert "未登录 · 仅浏览" in center.text
    assert "去商城登录后领取" in center.text
    assert "请先在商城登录买家账号后再领取优惠券" in center.text
    assert "请先从商城登录买家账号后查看我的优惠券" in center.text
    assert "去商城登录 →" in center.text
    assert 'id="user-switch-form"' not in center.text
    assert 'id="user-id-input"' not in center.text
    assert "switchUser(" not in center.text
    assert 'userId: "1"' not in center.text
    assert 'return "1";' not in center.text
