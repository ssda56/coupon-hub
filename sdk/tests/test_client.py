"""Offline contract tests for AsyncCouponClient using httpx.MockTransport."""

from __future__ import annotations

import asyncio
import hashlib
import json
from decimal import Decimal

import httpx
import pytest
from coupon_sdk import (
    AsyncCouponClient,
    CouponConflictError,
    CouponServiceError,
    CouponUnavailableError,
    LockResponse,
    PreviewResponse,
    RedeemResponse,
    ReleaseResponse,
    make_idempotency_key,
)

PREVIEW_PAYLOAD = {
    "available_coupons": [
        {
            "coupon_id": "2100000000000000001",
            "template_id": "2100000000000000002",
            "shop_number": "S-01",
            "discount_amount": "10.00",
            "payable_amount": "89.50",
        },
        {
            "coupon_id": "2100000000000000003",
            "template_id": "2100000000000000002",
            "shop_number": "S-01",
            "discount_amount": "5.00",
            "payable_amount": "94.50",
        },
    ],
    "best_coupon_id": "2100000000000000001",
    "payable_amount": "89.50",
}

LOCK_PAYLOAD = {
    "coupon_id": "2100000000000000001",
    "order_id": "order-001",
    "status": "LOCKED",
}
REDEEM_PAYLOAD = {
    "coupon_id": "2100000000000000001",
    "order_id": "order-001",
    "status": "USED",
}
RELEASE_PAYLOAD = {
    "coupon_id": "2100000000000000001",
    "order_id": "order-001",
    "status": "UNUSED",
}


def test_all_methods_use_contract_paths_and_json_bodies() -> None:
    seen: list[tuple[str, str, dict[str, object]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        seen.append((request.method, request.url.path, body))
        if request.url.path == "/api/v1/coupons/preview":
            return httpx.Response(200, json=PREVIEW_PAYLOAD)
        if request.url.path == "/api/v1/coupons/lock":
            return httpx.Response(200, json=LOCK_PAYLOAD)
        if request.url.path == "/api/v1/coupons/redeem":
            return httpx.Response(200, json=REDEEM_PAYLOAD)
        if request.url.path == "/api/v1/coupons/release":
            return httpx.Response(200, json=RELEASE_PAYLOAD)
        return httpx.Response(500)

    async def scenario() -> tuple[PreviewResponse, LockResponse, RedeemResponse, ReleaseResponse]:
        transport = httpx.MockTransport(handler)
        async with AsyncCouponClient("https://coupon.example", transport=transport) as client:
            preview = await client.preview("user-001", "S-01", "99.50")
            locked = await client.lock(
                "user-001", "2100000000000000001", "order-001", Decimal("99.50")
            )
            redeemed = await client.redeem("user-001", "2100000000000000001", "order-001")
            released = await client.release("user-001", "2100000000000000001", "order-001")
            return preview, locked, redeemed, released

    preview, locked, redeemed, released = asyncio.run(scenario())

    assert isinstance(preview, PreviewResponse)
    assert preview.best_coupon_id == "2100000000000000001"
    assert preview.payable_amount == Decimal("89.50")
    assert isinstance(preview.payable_amount, Decimal)
    assert preview.available_coupons[0].discount_amount == Decimal("10.00")
    assert isinstance(preview.available_coupons[0].discount_amount, Decimal)
    assert preview.available_coupons[0].coupon_id == "2100000000000000001"
    assert isinstance(preview.available_coupons[0].coupon_id, str)
    assert locked.status == "LOCKED"
    assert isinstance(locked, LockResponse)
    assert redeemed.status == "USED"
    assert isinstance(redeemed, RedeemResponse)
    assert released.status == "UNUSED"
    assert isinstance(released, ReleaseResponse)

    assert [entry[1] for entry in seen] == [
        "/api/v1/coupons/preview",
        "/api/v1/coupons/lock",
        "/api/v1/coupons/redeem",
        "/api/v1/coupons/release",
    ]
    assert all(entry[0] == "POST" for entry in seen)
    assert seen[0][2] == {
        "user_id": "user-001",
        "shop_number": "S-01",
        "order_amount": "99.50",
    }
    assert seen[1][2] == {
        "user_id": "user-001",
        "coupon_id": "2100000000000000001",
        "order_id": "order-001",
        "order_amount": "99.50",
    }
    assert seen[2][2] == {
        "user_id": "user-001",
        "coupon_id": "2100000000000000001",
        "order_id": "order-001",
    }
    assert seen[3][2] == seen[2][2]
    assert all(
        isinstance(value, str) for body in (seen[0][2], seen[1][2]) for value in body.values()
    )


def test_idempotency_key_is_sha256_of_operation_and_canonical_arguments() -> None:
    arguments = {"user_id": "u-1", "shop_number": "S-01", "order_amount": "99.50"}
    canonical = json.dumps(arguments, sort_keys=True, separators=(",", ":"))
    expected = hashlib.sha256(f"preview:{canonical}".encode()).hexdigest()
    assert make_idempotency_key("preview", arguments) == expected
    assert len(expected) == 64
    assert expected == expected.lower()
    assert make_idempotency_key("preview", dict(reversed(list(arguments.items())))) == expected
    assert make_idempotency_key("preview", {**arguments, "order_amount": "1.00"}) != expected
    assert make_idempotency_key("lock", arguments) != expected


def test_idempotency_header_is_deterministic_across_clients_and_changes_with_arguments() -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers["Idempotency-Key"])
        return httpx.Response(200, json=PREVIEW_PAYLOAD)

    async def scenario() -> None:
        for _ in range(2):
            async with AsyncCouponClient(
                "https://coupon.example", transport=httpx.MockTransport(handler)
            ) as client:
                await client.preview("user-001", "S-01", "99.50")
            async with AsyncCouponClient(
                "https://coupon.example", transport=httpx.MockTransport(handler)
            ) as client:
                await client.preview("user-001", "S-01", "10.00")

    asyncio.run(scenario())
    assert seen[0] == seen[2]
    assert seen[1] == seen[3]
    assert seen[0] != seen[1]
    assert seen[0] == make_idempotency_key(
        "preview", {"user_id": "user-001", "shop_number": "S-01", "order_amount": "99.50"}
    )


def test_409_maps_to_coupon_conflict_error_without_retry() -> None:
    calls = 0
    delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(409, json={"detail": "coupon already locked"})

    async def fake_sleep(delay: float) -> None:
        delays.append(delay)

    async def scenario() -> CouponConflictError:
        transport = httpx.MockTransport(handler)
        async with AsyncCouponClient(
            "https://coupon.example", transport=transport, max_retries=3, sleep=fake_sleep
        ) as client:
            with pytest.raises(CouponConflictError) as info:
                await client.lock("user-001", "2100000000000000001", "order-001", "99.50")
            return info.value

    error = asyncio.run(scenario())
    assert isinstance(error, CouponServiceError)
    assert error.status_code == 409
    assert error.payload == {"detail": "coupon already locked"}
    assert error.response is not None
    assert error.response.status_code == 409
    assert calls == 1
    assert delays == []


def test_422_maps_to_coupon_service_error_and_is_not_retried() -> None:
    calls = 0
    body = {"detail": [{"loc": ["body", "order_amount"], "msg": "invalid"}]}

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(422, json=body)

    async def scenario() -> CouponServiceError:
        transport = httpx.MockTransport(handler)
        async with AsyncCouponClient(
            "https://coupon.example", transport=transport, max_retries=3
        ) as client:
            with pytest.raises(CouponServiceError) as info:
                await client.preview("user-001", "S-01", "99.50")
            return info.value

    error = asyncio.run(scenario())
    assert type(error) is CouponServiceError
    assert error.status_code == 422
    assert error.payload == body
    assert error.response is not None
    assert calls == 1


@pytest.mark.parametrize("status", [429, 502, 503, 504])
def test_retryable_statuses_retry_with_bounded_backoff_then_raise_unavailable(status: int) -> None:
    calls = 0
    delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(status, json={"detail": "try later"})

    async def fake_sleep(delay: float) -> None:
        delays.append(delay)

    async def scenario() -> CouponUnavailableError:
        transport = httpx.MockTransport(handler)
        async with AsyncCouponClient(
            "https://coupon.example",
            transport=transport,
            max_retries=2,
            backoff_base=0.1,
            backoff_max=0.15,
            sleep=fake_sleep,
        ) as client:
            with pytest.raises(CouponUnavailableError) as info:
                await client.redeem("user-001", "2100000000000000001", "order-001")
            return info.value

    error = asyncio.run(scenario())
    assert error.status_code == status
    assert error.payload == {"detail": "try later"}
    assert calls == 3
    assert delays == [0.1, 0.15]


def test_retryable_status_then_success_reuses_the_same_idempotency_key() -> None:
    seen_keys: list[str] = []
    delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_keys.append(request.headers["Idempotency-Key"])
        if len(seen_keys) == 1:
            return httpx.Response(503, json={"detail": "busy"})
        return httpx.Response(200, json=PREVIEW_PAYLOAD)

    async def fake_sleep(delay: float) -> None:
        delays.append(delay)

    async def scenario() -> PreviewResponse:
        transport = httpx.MockTransport(handler)
        async with AsyncCouponClient(
            "https://coupon.example", transport=transport, max_retries=2, sleep=fake_sleep
        ) as client:
            return await client.preview("user-001", "S-01", "99.50")

    result = asyncio.run(scenario())
    assert isinstance(result, PreviewResponse)
    assert len(seen_keys) == 2
    assert seen_keys[0] == seen_keys[1]
    assert len(delays) == 1


def test_network_error_retries_then_maps_exhaustion_to_coupon_unavailable_error() -> None:
    calls = 0
    delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectError("connection refused", request=request)

    async def fake_sleep(delay: float) -> None:
        delays.append(delay)

    async def scenario() -> CouponUnavailableError:
        transport = httpx.MockTransport(handler)
        async with AsyncCouponClient(
            "https://coupon.example",
            transport=transport,
            max_retries=2,
            backoff_base=0.1,
            backoff_max=5.0,
            sleep=fake_sleep,
        ) as client:
            with pytest.raises(CouponUnavailableError) as info:
                await client.release("user-001", "2100000000000000001", "order-001")
            return info.value

    error = asyncio.run(scenario())
    assert error.status_code is None
    assert error.payload is None
    assert isinstance(error.__cause__, httpx.TransportError)
    assert calls == 3
    assert delays == [0.1, 0.2]


def test_non_retryable_5xx_and_other_http_errors_map_to_documented_classes() -> None:
    cases = [
        (500, CouponUnavailableError),
        (404, CouponUnavailableError),
        (400, CouponServiceError),
    ]
    for status, expected_type in cases:
        calls = 0

        def handler(request: httpx.Request, _status: int = status) -> httpx.Response:
            nonlocal calls
            calls += 1
            return httpx.Response(_status, json={"detail": "nope"})

        async def scenario(_handler=handler) -> CouponServiceError:
            transport = httpx.MockTransport(_handler)
            async with AsyncCouponClient(
                "https://coupon.example", transport=transport, max_retries=2
            ) as client:
                with pytest.raises(CouponServiceError) as info:
                    await client.redeem("user-001", "2100000000000000001", "order-001")
                return info.value

        error = asyncio.run(scenario())
        assert type(error) is expected_type
        assert error.status_code == status
        assert calls == 1


def test_async_context_manager_and_explicit_aclose_own_and_close_client() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=PREVIEW_PAYLOAD)

    async def scenario() -> None:
        client = AsyncCouponClient("https://coupon.example", transport=httpx.MockTransport(handler))
        assert client.owns_client is True
        assert client.is_closed is False
        async with client as entered:
            assert entered is client
            assert client.is_closed is False
        assert client.is_closed is True
        assert client.client.is_closed is True
        await client.aclose()

        other = AsyncCouponClient("https://coupon.example", transport=httpx.MockTransport(handler))
        await other.aclose()
        assert other.is_closed is True
        assert other.client.is_closed is True
        with pytest.raises(RuntimeError):
            await other.preview("user-001", "S-01", "99.50")

    asyncio.run(scenario())


def test_explicitly_injected_client_is_not_owned_or_closed() -> None:
    async def scenario() -> None:
        raw = httpx.AsyncClient(
            base_url="https://coupon.example/",
            transport=httpx.MockTransport(lambda r: httpx.Response(200, json=PREVIEW_PAYLOAD)),
        )
        wrapper = AsyncCouponClient(client=raw)
        assert wrapper.owns_client is False
        async with wrapper:
            result = await wrapper.preview("user-001", "S-01", "99.50")
            assert isinstance(result, PreviewResponse)
        assert wrapper.is_closed is True
        assert raw.is_closed is False
        await raw.aclose()

    asyncio.run(scenario())


def test_constructor_accepts_float_and_httpx_timeout_and_rejects_unbounded_retries() -> None:
    async def scenario() -> None:
        for timeout in (1.5, httpx.Timeout(2.0, connect=1.0)):
            async with AsyncCouponClient(
                "https://coupon.example", timeout=timeout, max_retries=0
            ) as client:
                assert client.timeout is timeout or client.timeout == timeout
                assert client.max_retries == 0
        assert AsyncCouponClient("https://coupon.example").max_retries == 2

    asyncio.run(scenario())
    for bad in (-1, float("inf")):
        with pytest.raises(ValueError):
            AsyncCouponClient("https://coupon.example", max_retries=bad)


def test_non_string_ids_are_rejected_before_any_request() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json=PREVIEW_PAYLOAD)

    async def scenario() -> None:
        async with AsyncCouponClient(
            "https://coupon.example", transport=httpx.MockTransport(handler)
        ) as client:
            with pytest.raises(TypeError):
                await client.preview(1001, "S-01", "99.50")
            with pytest.raises(TypeError):
                await client.redeem("user-001", 2100000000000000001, "order-001")

    asyncio.run(scenario())
    assert calls == 0
