"""Unit tests for claim_coupon.lua and rollback_coupon.lua using fakeredis[lua]."""

import time
from pathlib import Path

import fakeredis.aioredis

LUA_DIR = Path(__file__).resolve().parents[2] / "app" / "domain" / "lua"


async def test_claim_lua_enforces_user_limit_and_prevents_oversell() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    claim_script = redis.register_script((LUA_DIR / "claim_coupon.lua").read_text(encoding="utf-8"))
    rollback_script = redis.register_script(
        (LUA_DIR / "rollback_coupon.lua").read_text(encoding="utf-8")
    )

    tpl_id = 9001
    now = int(time.time())
    meta_key = f"coupon:tpl:meta:{tpl_id}"
    stock_key = f"coupon:tpl:stock:{tpl_id}"
    users_key = f"coupon:tpl:users:{tpl_id}"

    await redis.hset(
        meta_key,
        mapping={
            "valid_start_ts": str(now - 60),
            "valid_end_ts": str(now + 3600),
            "limit_per_user": "1",
            "status": "1",
        },
    )
    await redis.set(stock_key, "2")

    # User 101 succeeds (stock 2 -> 1)
    assert await claim_script(keys=[meta_key, stock_key, users_key], args=["101", str(now)]) == [
        0,
        1,
        1,
    ]
    # User 101 duplicate claim rejected (LIMIT_EXCEEDED = 4)
    assert await claim_script(keys=[meta_key, stock_key, users_key], args=["101", str(now)]) == [
        4,
        1,
        1,
    ]
    # User 102 succeeds (stock 1 -> 0)
    assert await claim_script(keys=[meta_key, stock_key, users_key], args=["102", str(now)]) == [
        0,
        1,
        0,
    ]
    # User 103 rejected (SOLD_OUT = 3)
    assert await claim_script(keys=[meta_key, stock_key, users_key], args=["103", str(now)]) == [
        3,
        0,
        0,
    ]

    # Rollback User 102 restores stock 0 -> 1 and allows re-claim
    assert await rollback_script(keys=[stock_key, users_key], args=["102"]) == [1, 1]
    assert await claim_script(keys=[meta_key, stock_key, users_key], args=["103", str(now)]) == [
        0,
        1,
        0,
    ]

    await redis.aclose()
