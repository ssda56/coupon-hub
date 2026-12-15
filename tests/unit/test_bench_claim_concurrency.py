"""Offline tests for claim benchmark acceptance rules."""

from argparse import Namespace
from collections import Counter

import pytest

from scripts.bench_claim_concurrency import (
    _expected_unique_users,
    _live_codes_are_consistent,
    _run_embedded,
)


def test_live_benchmark_rejects_all_sold_out_when_stock_remains() -> None:
    args = Namespace(requests=1000, stock=100, unique_users=True, user_limit=1)
    codes = Counter({0: 0, 3: 1000})

    assert _live_codes_are_consistent(args, codes) is False


def test_live_benchmark_accepts_expected_stock_conservation() -> None:
    args = Namespace(requests=1000, stock=100, unique_users=True, user_limit=1)
    codes = Counter({0: 100, 3: 900})

    assert _live_codes_are_consistent(args, codes) is True


def test_live_benchmark_same_user_expects_limit_exceeded() -> None:
    args = Namespace(requests=1000, stock=100, unique_users=False, user_limit=1)
    codes = Counter({0: 1, 4: 999})

    assert _live_codes_are_consistent(args, codes) is True


@pytest.mark.parametrize(
    ("successes", "unique_users", "expected"),
    [(0, False, 0), (1, False, 1), (3, False, 1), (100, True, 100)],
)
def test_expected_unique_users(successes: int, unique_users: bool, expected: int) -> None:
    assert _expected_unique_users(successes, unique_users=unique_users) == expected


async def test_embedded_same_user_limit_three_is_consistent() -> None:
    args = Namespace(
        requests=10,
        concurrency=5,
        stock=100,
        unique_users=False,
        user_limit=3,
        template_id=9101,
        user_base=1_000_000,
    )

    result, ok = await _run_embedded(args)

    assert ok is True
    assert result["success"] == 3
    assert result["limit_exceeded"] == 7
    assert result["unique_users"] == 1
    assert result["remaining_stock"] == 97
    assert result["enqueued_jobs"] == 3
    assert result["consistent"] is True
