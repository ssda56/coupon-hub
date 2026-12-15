"""Offline tests for fixed cloud database isolation and safe URL construction."""

import pytest
from pydantic import ValidationError

from app.core.config import Settings
from scripts.init_sharded_db import validate_initialization_targets


def test_settings_only_allow_the_two_coupon_databases() -> None:
    settings = Settings()
    assert [settings.shard_db_name(idx) for idx in range(2)] == ["coupon_db_0", "coupon_db_1"]
    assert settings.build_mysql_url("coupon_db_0").database == "coupon_db_0"
    assert settings.build_mysql_url("coupon_db_1").database == "coupon_db_1"
    validate_initialization_targets(settings)


@pytest.mark.parametrize(
    "overrides",
    [
        {"db_shard_prefix": "rag_hub"},
        {"db_shard_count": 3},
        {"table_shards_per_db": 8},
    ],
)
def test_settings_reject_topology_changes(overrides: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        Settings.model_validate(overrides)


def test_mysql_url_rejects_unrelated_schema() -> None:
    with pytest.raises(ValueError, match="only coupon_db_0 and coupon_db_1"):
        Settings().build_mysql_url("rag_hub_docs")


@pytest.mark.parametrize("value", [None, "", "   "])
def test_shop_public_url_empty_values_normalize_to_none(value: str | None) -> None:
    assert Settings(shop_public_url=value).shop_public_url is None


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("  http://127.0.0.1:8002///  ", "http://127.0.0.1:8002"),
        ("https://shop.example.com/", "https://shop.example.com"),
    ],
)
def test_shop_public_url_is_normalized(value: str, expected: str) -> None:
    assert Settings(shop_public_url=value).shop_public_url == expected


@pytest.mark.parametrize(
    "value",
    [
        "ftp://shop.example.com",
        "shop.example.com",
        "http://",
        "https://shop.example.com\n",
        "http://127.0.0.1:8002\x00",
    ],
)
def test_shop_public_url_rejects_invalid_schemes_and_control_characters(value: str) -> None:
    with pytest.raises(ValidationError):
        Settings(shop_public_url=value)
