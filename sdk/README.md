# coupon-sdk

Independent async Python client for the coupon-hub coupon lifecycle API.

```python
from decimal import Decimal

from coupon_sdk import AsyncCouponClient

async with AsyncCouponClient(base_url="http://127.0.0.1:8001") as client:
    preview = await client.preview(user_id="1001", shop_number="42", order_amount="99.50")
    coupon_id = preview.best_coupon_id
    locked = await client.lock(
        user_id="1001",
        coupon_id=coupon_id,
        order_id="202612150001",
        order_amount=Decimal("99.50"),
    )
    used = await client.redeem(user_id="1001", coupon_id=coupon_id, order_id="202612150001")
```

Every request carries an `Idempotency-Key` header: the lowercase hex SHA-256 digest of
`operation + ":" + canonical_arguments`, where canonical arguments are compact, key-sorted JSON.
Retries reuse the same key.

Failures map to `CouponConflictError` (409), `CouponUnavailableError` (404/429/5xx or
network exhaustion) or `CouponServiceError` (all other HTTP errors). The base exception
exposes `status_code` and `payload` when a response was received.
