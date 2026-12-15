"""Async HTTP client for the coupon-hub coupon lifecycle API."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
from collections.abc import Awaitable, Callable, Mapping
from decimal import Decimal, InvalidOperation
from types import TracebackType
from typing import Any

import httpx
from pydantic import BaseModel

from .exceptions import CouponConflictError, CouponServiceError, CouponUnavailableError
from .models import LockResponse, PreviewResponse, RedeemResponse, ReleaseResponse

PREVIEW_PATH = "/api/v1/coupons/preview"
LOCK_PATH = "/api/v1/coupons/lock"
REDEEM_PATH = "/api/v1/coupons/redeem"
RELEASE_PATH = "/api/v1/coupons/release"

RETRYABLE_STATUS_CODES = frozenset({429, 502, 503, 504})

DEFAULT_TIMEOUT = 10.0
DEFAULT_MAX_RETRIES = 2
DEFAULT_BACKOFF_BASE = 0.1
DEFAULT_BACKOFF_MAX = 1.0

AmountLike = str | Decimal | int | float
SleepFunction = Callable[[float], Awaitable[None]]


def make_idempotency_key(operation: str, arguments: Mapping[str, Any]) -> str:
    """Return the deterministic Idempotency-Key for an operation and its arguments.

    The key is the lowercase hex SHA-256 digest of ``operation + ":" +
    canonical_arguments`` where ``canonical_arguments`` is the recursively
    key-sorted compact JSON encoding of the argument mapping. Retries always
    reuse the same key because they reuse the same operation and arguments.
    """
    canonical_arguments = json.dumps(
        arguments, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str
    )
    material = f"{operation}:{canonical_arguments}".encode()
    return hashlib.sha256(material).hexdigest()


# Readable aliases for the same deterministic key helper.
build_idempotency_key = make_idempotency_key
compute_idempotency_key = make_idempotency_key


def _require_string(name: str, value: object) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{name} must be a str, got {type(value).__name__}")
    return value


def _amount_text(value: AmountLike) -> str:
    if isinstance(value, bool):
        raise TypeError("order_amount must be a decimal string or Decimal")
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("order_amount must be finite")
        return format(value, "f")
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("order_amount must be finite")
        return str(value)
    if isinstance(value, str):
        text = value.strip()
        try:
            parsed = Decimal(text)
        except InvalidOperation as exc:
            raise ValueError(f"order_amount is not a valid decimal: {value!r}") from exc
        if not parsed.is_finite():
            raise ValueError("order_amount must be finite")
        return text
    raise TypeError("order_amount must be a decimal string or Decimal")


def _validate_max_retries(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("max_retries must be a finite, non-negative integer")
    if value < 0:
        raise ValueError("max_retries must be a finite, non-negative integer")
    return value


def _validate_backoff(name: str, value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite, non-negative number")
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise ValueError(f"{name} must be a finite, non-negative number")
    return number


def _parse_model[T: BaseModel](model_type: type[T], payload: Any, response: httpx.Response) -> T:
    try:
        return model_type.model_validate(payload)
    except ValueError as exc:
        raise CouponServiceError(
            f"Invalid {model_type.__name__} response from coupon API",
            status_code=response.status_code,
            payload=payload,
            response=response,
        ) from exc


class AsyncCouponClient:
    """Async client for the coupon preview, lock, redeem, and release API."""

    def __init__(
        self,
        base_url: str | None = None,
        timeout: float | httpx.Timeout = DEFAULT_TIMEOUT,
        max_retries: int = DEFAULT_MAX_RETRIES,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        client: httpx.AsyncClient | None = None,
        http_client: httpx.AsyncClient | None = None,
        backoff_base: float = DEFAULT_BACKOFF_BASE,
        backoff_max: float = DEFAULT_BACKOFF_MAX,
        sleep: SleepFunction | None = None,
    ) -> None:
        if client is not None and http_client is not None:
            raise ValueError("Pass only one of client or http_client.")
        injected = client if client is not None else http_client
        if injected is not None and transport is not None:
            raise ValueError("transport cannot be combined with an injected client.")

        self._max_retries = _validate_max_retries(max_retries)
        self._backoff_base = _validate_backoff("backoff_base", backoff_base)
        self._backoff_max = _validate_backoff("backoff_max", backoff_max)
        if self._backoff_max < self._backoff_base:
            raise ValueError("backoff_max must be greater than or equal to backoff_base")
        self._timeout = timeout
        self._sleep = sleep
        self._closed = False

        if injected is None:
            if base_url is None or not str(base_url).strip():
                raise ValueError("base_url is required when no client is injected")
            self._base_url = str(base_url).strip().rstrip("/")
            self._owns_client = True
            self._client = httpx.AsyncClient(
                base_url=self._base_url + "/", timeout=timeout, transport=transport
            )
        else:
            self._owns_client = False
            self._client = injected
            if base_url is not None:
                self._base_url = str(base_url).strip().rstrip("/")
            else:
                self._base_url = str(injected.base_url).strip().rstrip("/")
            if not self._base_url:
                raise ValueError("base_url is required when the injected client has none")

    @property
    def base_url(self) -> str:
        """The normalized API base URL used for requests."""
        return self._base_url

    @property
    def timeout(self) -> float | httpx.Timeout:
        """The timeout passed to the underlying httpx client."""
        return self._timeout

    @property
    def max_retries(self) -> int:
        """The maximum number of retry attempts after the first request."""
        return self._max_retries

    @property
    def client(self) -> httpx.AsyncClient:
        """The underlying httpx.AsyncClient."""
        return self._client

    @property
    def owns_client(self) -> bool:
        """Whether this client owns (and will close) the underlying httpx client."""
        return self._owns_client

    @property
    def is_closed(self) -> bool:
        """Whether this client has been closed."""
        return self._closed or self._client.is_closed

    async def __aenter__(self) -> AsyncCouponClient:
        self._ensure_open()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Close the owned httpx client. Safe to call more than once."""
        if self._closed:
            return
        self._closed = True
        if self._owns_client:
            await self._client.aclose()

    def _ensure_open(self) -> None:
        if self._closed or self._client.is_closed:
            raise RuntimeError("AsyncCouponClient is closed")

    async def preview(
        self, user_id: str, shop_number: str, order_amount: AmountLike
    ) -> PreviewResponse:
        """Preview the coupons available for a user at a shop."""
        arguments = {
            "user_id": _require_string("user_id", user_id),
            "shop_number": _require_string("shop_number", shop_number),
            "order_amount": _amount_text(order_amount),
        }
        payload, response = await self._request("preview", PREVIEW_PATH, arguments)
        return _parse_model(PreviewResponse, payload, response)

    async def lock(
        self,
        user_id: str,
        coupon_id: str,
        order_id: str,
        order_amount: AmountLike,
    ) -> LockResponse:
        """Lock a coupon for an order."""
        arguments = {
            "user_id": _require_string("user_id", user_id),
            "coupon_id": _require_string("coupon_id", coupon_id),
            "order_id": _require_string("order_id", order_id),
            "order_amount": _amount_text(order_amount),
        }
        payload, response = await self._request("lock", LOCK_PATH, arguments)
        return _parse_model(LockResponse, payload, response)

    async def redeem(self, user_id: str, coupon_id: str, order_id: str) -> RedeemResponse:
        """Redeem a locked coupon for an order."""
        arguments = {
            "user_id": _require_string("user_id", user_id),
            "coupon_id": _require_string("coupon_id", coupon_id),
            "order_id": _require_string("order_id", order_id),
        }
        payload, response = await self._request("redeem", REDEEM_PATH, arguments)
        return _parse_model(RedeemResponse, payload, response)

    async def release(self, user_id: str, coupon_id: str, order_id: str) -> ReleaseResponse:
        """Release a locked coupon for an order."""
        arguments = {
            "user_id": _require_string("user_id", user_id),
            "coupon_id": _require_string("coupon_id", coupon_id),
            "order_id": _require_string("order_id", order_id),
        }
        payload, response = await self._request("release", RELEASE_PATH, arguments)
        return _parse_model(ReleaseResponse, payload, response)

    async def _request(
        self, operation: str, path: str, arguments: dict[str, str]
    ) -> tuple[Any, httpx.Response]:
        response = await self._send_with_retries(operation, path, arguments)
        if not 200 <= response.status_code < 300:
            self._raise_http_error(response)
        try:
            payload = response.json()
        except ValueError as exc:
            raise CouponServiceError(
                f"Coupon API returned a non-JSON response with HTTP {response.status_code}",
                status_code=response.status_code,
                payload=response.text,
                response=response,
            ) from exc
        return payload, response

    async def _send_with_retries(
        self, operation: str, path: str, arguments: dict[str, str]
    ) -> httpx.Response:
        self._ensure_open()
        idempotency_key = make_idempotency_key(operation, arguments)
        headers = {"Idempotency-Key": idempotency_key, "Accept": "application/json"}
        url = f"{self._base_url}{path}"
        attempt = 0
        while True:
            try:
                response = await self._client.post(url, json=arguments, headers=headers)
            except httpx.TransportError as exc:
                if attempt >= self._max_retries:
                    raise CouponUnavailableError(
                        f"Coupon API request failed after {attempt + 1} attempt(s): {exc}"
                    ) from exc
                await self._sleep_before_retry(attempt)
                attempt += 1
                continue
            if response.status_code in RETRYABLE_STATUS_CODES and attempt < self._max_retries:
                await self._sleep_before_retry(attempt)
                attempt += 1
                continue
            return response

    async def _sleep_before_retry(self, retry_index: int) -> None:
        delay = min(self._backoff_base * (2**retry_index), self._backoff_max)
        if self._sleep is not None:
            await self._sleep(delay)
        else:
            await asyncio.sleep(delay)

    def _raise_http_error(self, response: httpx.Response) -> None:
        status = response.status_code
        try:
            payload = response.json()
        except ValueError:
            payload = response.text
        detail = payload.get("detail") if isinstance(payload, dict) else payload
        message = f"Coupon API returned HTTP {status}"
        if detail is not None and detail != "":
            message = f"{message}: {detail}"
        if status == 409:
            raise CouponConflictError(
                message, status_code=status, payload=payload, response=response
            )
        if status == 404 or status == 429 or 500 <= status < 600:
            raise CouponUnavailableError(
                message, status_code=status, payload=payload, response=response
            )
        raise CouponServiceError(message, status_code=status, payload=payload, response=response)


__all__ = [
    "AsyncCouponClient",
    "build_idempotency_key",
    "compute_idempotency_key",
    "make_idempotency_key",
]
