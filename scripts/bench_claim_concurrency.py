"""Concurrent coupon-claim benchmark with offline embedded and live HTTP modes."""

import argparse
import asyncio
import json
import logging
import math
import sys
import time
from collections import Counter
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import fakeredis.aioredis
import httpx
from sqlalchemy import text

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core.config import get_settings
from app.core.logging import configure_logging
from app.core.redis_client import RedisManager
from app.core.sharding import ShardingRouter
from app.domain.schemas import ClaimCouponRequest
from app.services.claim_service import ClaimService

LUA_DIR = Path(__file__).resolve().parents[1] / "app" / "domain" / "lua"


class EmbeddedQueue:
    def __init__(self, client: fakeredis.aioredis.FakeRedis) -> None:
        self.client = client
        self.jobs = 0
        self._scripts = {
            path.stem: client.register_script(path.read_text(encoding="utf-8"))
            for path in LUA_DIR.glob("*.lua")
        }

    def get_script(self, name: str) -> Any:
        return self._scripts[name]

    async def enqueue_job(self, _function: str, *, job_id: str, **_kwargs: Any) -> None:
        self.jobs += 1


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--embedded", action="store_true", help="use fakeredis without infrastructure"
    )
    parser.add_argument("--base-url", default="http://127.0.0.1:8001")
    parser.add_argument("--template-id", type=int, default=9001)
    parser.add_argument("--requests", type=int, default=1_000)
    parser.add_argument("--concurrency", type=int, default=100)
    parser.add_argument("--stock", type=int, default=None, help="expected initial stock")
    parser.add_argument("--user-base", type=int, default=1_000_000)
    parser.add_argument(
        "--unique-users",
        action="store_true",
        help="use a distinct user per request; otherwise hammer one user to verify the limit",
    )
    parser.add_argument("--user-limit", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=10.0)
    parser.add_argument("--check-redis", action="store_true")
    parser.add_argument("--check-mysql", action="store_true")
    parser.add_argument("--parity-timeout", type=float, default=30.0)
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args()
    if args.requests <= 0 or args.concurrency <= 0:
        parser.error("--requests and --concurrency must be positive")
    if args.stock is not None and args.stock < 0:
        parser.error("--stock must be non-negative")
    if args.user_limit <= 0:
        parser.error("--user-limit must be positive")
    return args


def _percentile(values: list[float], percentile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(max(math.ceil(percentile * len(ordered)) - 1, 0), len(ordered) - 1)
    return ordered[index]


async def _run_claims(
    claim: Callable[[int], Awaitable[int]],
    *,
    requests: int,
    concurrency: int,
    user_base: int,
    unique_users: bool,
) -> tuple[list[float], Counter[int], float]:
    latencies: list[float] = []
    codes: Counter[int] = Counter()
    next_index = 0

    async def worker() -> None:
        nonlocal next_index
        while True:
            index = next_index
            next_index += 1
            if index >= requests:
                return
            started = time.perf_counter()
            try:
                user_id = user_base + index if unique_users else user_base
                code = await claim(user_id)
            except Exception:
                code = -1
            latencies.append((time.perf_counter() - started) * 1000)
            codes[code] += 1

    started = time.perf_counter()
    await asyncio.gather(*(worker() for _ in range(min(concurrency, requests))))
    return latencies, codes, time.perf_counter() - started


def _result(
    mode: str,
    args: argparse.Namespace,
    latencies: list[float],
    codes: Counter[int],
    elapsed: float,
) -> dict[str, Any]:
    return {
        "mode": mode,
        "requests": args.requests,
        "concurrency": args.concurrency,
        "unique_users": args.unique_users,
        "user_limit": args.user_limit,
        "success": codes[0],
        "sold_out": codes[3],
        "limit_exceeded": codes[4],
        "not_found": codes[1],
        "not_in_window": codes[2],
        "errors": codes[-1],
        "elapsed_seconds": round(elapsed, 4),
        "qps": round(args.requests / elapsed, 2) if elapsed else 0,
        "p50_ms": round(_percentile(latencies, 0.50), 3),
        "p95_ms": round(_percentile(latencies, 0.95), 3),
        "p99_ms": round(_percentile(latencies, 0.99), 3),
    }


def _live_codes_are_consistent(args: argparse.Namespace, codes: Counter[int]) -> bool:
    if codes[-1] or codes[1] or codes[2]:
        return False
    if codes[0] + codes[3] + codes[4] != args.requests:
        return False
    if args.stock is None:
        return True
    success, sold_out, limit = _expected_claim_counts(args, args.stock)
    return codes[0] == success and codes[3] == sold_out and codes[4] == limit


def _expected_claim_counts(args: argparse.Namespace, stock: int) -> tuple[int, int, int]:
    if args.unique_users:
        success = min(args.requests, stock)
        return success, args.requests - success, 0
    if stock < args.user_limit:
        success = min(args.requests, stock)
        return success, args.requests - success, 0
    success = min(args.requests, args.user_limit)
    return success, 0, args.requests - success


def _expected_unique_users(expected_success: int, *, unique_users: bool) -> int:
    return expected_success if unique_users else int(expected_success > 0)


async def _run_embedded(args: argparse.Namespace) -> tuple[dict[str, Any], bool]:
    stock = args.stock if args.stock is not None else 100
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    now = int(time.time())
    await redis.hset(
        f"coupon:tpl:meta:{args.template_id}",
        mapping={
            "shop_number": "10001",
            "valid_start_ts": str(now - 60),
            "valid_end_ts": str(now + 3600),
            "limit_per_user": str(args.user_limit),
            "status": "1",
        },
    )
    await redis.set(f"coupon:tpl:stock:{args.template_id}", stock)
    queue = EmbeddedQueue(redis)
    service = ClaimService(ShardingRouter(), queue)  # type: ignore[arg-type]

    async def claim(user_id: int) -> int:
        response = await service.claim(
            ClaimCouponRequest(user_id=user_id, template_id=args.template_id)
        )
        return response.code

    latencies, codes, elapsed = await _run_claims(
        claim,
        requests=args.requests,
        concurrency=args.concurrency,
        user_base=args.user_base,
        unique_users=args.unique_users,
    )
    remaining = int(await redis.get(f"coupon:tpl:stock:{args.template_id}") or 0)
    users = int(await redis.hlen(f"coupon:tpl:users:{args.template_id}"))
    result = _result("embedded", args, latencies, codes, elapsed)
    result.update(
        {
            "initial_stock": stock,
            "remaining_stock": remaining,
            "unique_users": users,
            "enqueued_jobs": queue.jobs,
        }
    )
    expected_success, expected_sold_out, expected_limit = _expected_claim_counts(args, stock)
    expected_unique_users = _expected_unique_users(expected_success, unique_users=args.unique_users)
    ok = (
        codes[0] == expected_success
        and codes[3] == expected_sold_out
        and codes[4] == expected_limit
        and remaining == stock - expected_success
        and users == expected_unique_users
        and queue.jobs == expected_success
        and codes[-1] == 0
    )
    result["consistent"] = ok
    await redis.aclose()
    return result, ok


async def _run_live(args: argparse.Namespace) -> tuple[dict[str, Any], bool]:
    async with httpx.AsyncClient(base_url=args.base_url, timeout=args.timeout) as client:

        async def claim(user_id: int) -> int:
            response = await client.post(
                "/api/v1/coupons/claim",
                json={"user_id": user_id, "template_id": args.template_id},
            )
            if response.status_code != 200:
                return -1
            return int(response.json()["code"])

        latencies, codes, elapsed = await _run_claims(
            claim,
            requests=args.requests,
            concurrency=args.concurrency,
            user_base=args.user_base,
            unique_users=args.unique_users,
        )

    result = _result("live", args, latencies, codes, elapsed)
    ok = _live_codes_are_consistent(args, codes)
    if args.check_redis:
        redis_manager = RedisManager(get_settings())
        try:
            remaining = int(
                await redis_manager.client.get(f"coupon:tpl:stock:{args.template_id}") or 0
            )
            users = int(await redis_manager.client.hlen(f"coupon:tpl:users:{args.template_id}"))
            result.update({"remaining_stock": remaining, "unique_users": users})
            if args.stock is not None:
                ok = ok and remaining == args.stock - codes[0]
            expected_unique_users = _expected_unique_users(codes[0], unique_users=args.unique_users)
            ok = ok and users >= expected_unique_users
        finally:
            await redis_manager.close()
    if args.check_mysql:
        persisted = await _wait_for_mysql_parity(args.template_id, codes[0], args.parity_timeout)
        result["persisted_rows"] = persisted
        ok = ok and persisted == codes[0]
    result["consistent"] = ok
    return result, ok


async def _wait_for_mysql_parity(template_id: int, expected: int, timeout: float) -> int:
    router = ShardingRouter(get_settings())
    deadline = time.perf_counter() + timeout
    try:
        while True:
            total = 0
            for target in router.all_targets("t_user_coupon"):
                async with router.session(target.db_idx) as session:
                    result = await session.execute(
                        text(
                            f"SELECT COUNT(*) FROM `{target.table_name}` WHERE `template_id` = :id"
                        ),
                        {"id": template_id},
                    )
                    total += int(result.scalar_one())
            if total >= expected or time.perf_counter() >= deadline:
                return total
            await asyncio.sleep(0.25)
    finally:
        await router.close()


async def _main() -> int:
    args = _parse_args()
    configure_logging(level=logging.WARNING)
    result, ok = await (_run_embedded(args) if args.embedded else _run_live(args))
    payload = json.dumps(result, ensure_ascii=False, sort_keys=True)
    if args.output is not None:
        args.output.write_text(payload + "\n", encoding="utf-8")
    print(payload)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(_main()))
