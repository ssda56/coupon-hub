"""Unit tests for 2-DB x 4-Table application-layer sharding router."""

import pytest

from app.core.config import Settings
from app.core.sharding import ShardingRouter


def test_sharding_covers_all_8_shards_uniformly() -> None:
    router = ShardingRouter(Settings(db_shard_count=2, table_shards_per_db=4))
    counts: dict[tuple[str, str], int] = {}
    for key in range(800):
        target = router.route("t_user_coupon", key)
        pair = (target.db_name, target.table_name)
        counts[pair] = counts.get(pair, 0) + 1

    assert len(counts) == 8
    assert all(c == 100 for c in counts.values())


def test_negative_shard_key_rejected() -> None:
    router = ShardingRouter(Settings())
    with pytest.raises(ValueError, match="non-negative"):
        router.route("t_coupon_template", -1)
