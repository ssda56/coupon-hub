"""Exception hierarchy for the coupon SDK."""

from __future__ import annotations

from typing import Any


class CouponServiceError(Exception):
    """Base exception for coupon API failures.

    Carries the HTTP status code and decoded response payload when the failure
    came from an HTTP response.
    """

    def __init__(
        self,
        message: str = "Coupon service error",
        status_code: int | None = None,
        payload: Any = None,
        response: Any = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.payload = payload
        self.response = response

    @property
    def response_payload(self) -> Any:
        """Alias for ``payload`` (the decoded response body)."""
        return self.payload

    @property
    def response_body(self) -> Any:
        """Alias for ``payload`` (the decoded response body)."""
        return self.payload


class CouponConflictError(CouponServiceError):
    """Raised when the coupon service reports a conflict (HTTP 409)."""


class CouponUnavailableError(CouponServiceError):
    """Raised when the coupon service is unavailable (404/429/5xx or network exhaustion)."""
