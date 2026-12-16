"""Chain of Responsibility for coupon template parameter validation.

Handlers execute in ascending `order`. Each step records a `ValidationStepResult`
so callers and the visualization dashboard can inspect exact chain execution.
"""

from abc import ABC, abstractmethod
from datetime import UTC, datetime
from decimal import Decimal

from app.domain.schemas import CouponType, TemplateCreateRequest, ValidationStepResult


class TemplateValidationError(ValueError):
    """Raised when any handler in the chain rejects a coupon template request."""

    def __init__(self, handler_name: str, message: str, trace: list[ValidationStepResult]) -> None:
        self.handler_name = handler_name
        self.message = message
        self.trace = trace
        super().__init__(f"[{handler_name}] {message}")


class TemplateValidationHandler(ABC):
    """Abstract validation node in the Chain of Responsibility."""

    order: int = 0

    @property
    def name(self) -> str:
        return self.__class__.__name__

    @abstractmethod
    def validate(self, req: TemplateCreateRequest) -> None:
        """Raise ValueError with a concise reason if validation fails."""


class NotNullParamHandler(TemplateValidationHandler):
    order = 10

    def validate(self, req: TemplateCreateRequest) -> None:
        if not req.name.strip():
            raise ValueError("优惠券名称不能为空")
        if req.shop_number < 0:
            raise ValueError("商家编号 shop_number 必须为非负整数，0 表示平台通用券")


class BasicRuleHandler(TemplateValidationHandler):
    order = 20

    def validate(self, req: TemplateCreateRequest) -> None:
        if req.coupon_type is CouponType.INSTANT_DISCOUNT:
            if req.discount_amount <= Decimal("0"):
                raise ValueError("立减券优惠金额必须大于 0")
        elif req.coupon_type is CouponType.THRESHOLD_DISCOUNT:
            if req.threshold_amount <= Decimal("0") or req.discount_amount <= Decimal("0"):
                raise ValueError("满减券门槛与减免金额必须大于 0")
            if req.discount_amount >= req.threshold_amount:
                raise ValueError("满减券减免金额必须小于使用门槛")
        elif req.coupon_type is CouponType.PERCENT_DISCOUNT and (
            req.discount_rate is None or not (Decimal("0") < req.discount_rate < Decimal("1"))
        ):
            raise ValueError("折扣券折扣率必须在 (0, 1) 区间内")


class TimeWindowHandler(TemplateValidationHandler):
    order = 30

    def validate(self, req: TemplateCreateRequest) -> None:
        start = req.valid_start_time
        end = req.valid_end_time
        if start >= end:
            raise ValueError("生效时间必须早于过期时间")
        now = datetime.now(tz=end.tzinfo or UTC)
        if end <= now:
            raise ValueError("过期时间必须晚于当前时间")


class StockAndLimitHandler(TemplateValidationHandler):
    order = 40
    MAX_STOCK = 10_000_000

    def validate(self, req: TemplateCreateRequest) -> None:
        if req.stock <= 0 or req.stock > self.MAX_STOCK:
            raise ValueError(f"发行库存必须在 1 ~ {self.MAX_STOCK} 之间")
        if req.limit_per_user <= 0:
            raise ValueError("单人限领数量必须大于 0")
        if req.limit_per_user > req.stock:
            raise ValueError("单人限领数量不能超过总发行库存")


class TemplateValidationChain:
    """Executes registered handlers in ascending order and returns full trace."""

    def __init__(self, handlers: list[TemplateValidationHandler] | None = None) -> None:
        default_handlers: list[TemplateValidationHandler] = [
            NotNullParamHandler(),
            BasicRuleHandler(),
            TimeWindowHandler(),
            StockAndLimitHandler(),
        ]
        self._handlers = sorted(handlers or default_handlers, key=lambda h: h.order)

    def execute(self, req: TemplateCreateRequest) -> list[ValidationStepResult]:
        trace: list[ValidationStepResult] = []
        for handler in self._handlers:
            try:
                handler.validate(req)
                trace.append(
                    ValidationStepResult(
                        handler=handler.name,
                        order=handler.order,
                        passed=True,
                        message="OK",
                    )
                )
            except ValueError as exc:
                trace.append(
                    ValidationStepResult(
                        handler=handler.name,
                        order=handler.order,
                        passed=False,
                        message=str(exc),
                    )
                )
                raise TemplateValidationError(handler.name, str(exc), trace) from exc
        return trace
