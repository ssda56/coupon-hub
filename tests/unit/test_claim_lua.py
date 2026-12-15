"""Unit tests for claim_coupon.lua and rollback_coupon.lua using fakeredis[lua]."""

import asyncio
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


async def test_claim_lua_is_atomic_under_concurrency() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    claim_script = redis.register_script((LUA_DIR / "claim_coupon.lua").read_text(encoding="utf-8"))
    now = int(time.time())
    meta_key = "coupon:tpl:meta:9002"
    stock_key = "coupon:tpl:stock:9002"
    users_key = "coupon:tpl:users:9002"
    await redis.hset(
        meta_key,
        mapping={
            "valid_start_ts": str(now - 60),
            "valid_end_ts": str(now + 3600),
            "limit_per_user": "1",
            "status": "1",
        },
    )
    await redis.set(stock_key, 10)

    results = await asyncio.gather(
        *(
            claim_script(keys=[meta_key, stock_key, users_key], args=[str(user_id), str(now)])
            for user_id in range(100)
        )
    )

    assert sum(result[0] == 0 for result in results) == 10
    assert await redis.get(stock_key) == "0"
    assert await redis.hlen(users_key) == 10
    assert await redis.ttl(users_key) > 0
    await redis.aclose()


async def test_users_hash_inherits_positive_stock_ttl() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    claim_script = redis.register_script((LUA_DIR / "claim_coupon.lua").read_text(encoding="utf-8"))
    now = int(time.time())
    meta_key = "coupon:tpl:meta:9003"
    stock_key = "coupon:tpl:stock:9003"
    users_key = "coupon:tpl:users:9003"
    await redis.hset(
        meta_key,
        mapping={
            "valid_start_ts": str(now - 60),
            "valid_end_ts": str(now + 3600),
            "limit_per_user": "1",
            "status": "1",
        },
    )
    await redis.set(stock_key, 1, ex=300)
    assert await redis.ttl(users_key) == -2

    assert await claim_script(keys=[meta_key, stock_key, users_key], args=["101", str(now)]) == [
        0,
        1,
        0,
    ]

    stock_ttl = await redis.ttl(stock_key)
    users_ttl = await redis.ttl(users_key)
    assert stock_ttl > 0
    assert users_ttl > 0
    assert abs(stock_ttl - users_ttl) <= 1
    await redis.aclose()


async def test_users_hash_keeps_existing_ttl() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    claim_script = redis.register_script((LUA_DIR / "claim_coupon.lua").read_text(encoding="utf-8"))
    now = int(time.time())
    meta_key = "coupon:tpl:meta:9004"
    stock_key = "coupon:tpl:stock:9004"
    users_key = "coupon:tpl:users:9004"
    await redis.hset(
        meta_key,
        mapping={
            "valid_start_ts": str(now - 60),
            "valid_end_ts": str(now + 3600),
            "limit_per_user": "1",
            "status": "1",
        },
    )
    await redis.set(stock_key, 1, ex=300)
    await redis.hset(users_key, "101", 0)
    await redis.expire(users_key, 7200)

    await claim_script(keys=[meta_key, stock_key, users_key], args=["101", str(now)])

    assert await redis.ttl(users_key) > await redis.ttl(stock_key) + 60
    await redis.aclose()
