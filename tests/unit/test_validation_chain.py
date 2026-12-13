"""Unit tests for Chain of Responsibility coupon template validation."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from app.domain.schemas import CouponType, TemplateCreateRequest
from app.domain.validation_chain import TemplateValidationChain, TemplateValidationError


def _valid_request() -> TemplateCreateRequest:
    now = datetime.now(tz=UTC)
    return TemplateCreateRequest(
        name="双十二满100减20",
        shop_number=10001,
        coupon_type=CouponType.THRESHOLD_DISCOUNT,
        threshold_amount=Decimal("100.00"),
        discount_amount=Decimal("20.00"),
        stock=1000,
        limit_per_user=2,
        valid_start_time=now,
        valid_end_time=now + timedelta(days=7),
    )


def test_valid_template_passes_all_4_handlers() -> None:
    trace = TemplateValidationChain().execute(_valid_request())
    assert len(trace) == 4
    assert all(step.passed for step in trace)


def test_discount_exceeding_threshold_stops_at_basic_rule_handler() -> None:
    req = _valid_request().model_copy(update={"discount_amount": Decimal("120.00")})
    with pytest.raises(TemplateValidationError) as exc_info:
        TemplateValidationChain().execute(req)
    assert exc_info.value.handler_name == "BasicRuleHandler"
    assert len(exc_info.value.trace) == 2
    assert exc_info.value.trace[-1].passed is False
