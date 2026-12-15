"""Typed application settings loaded from `.env` via pydantic-settings."""

from functools import lru_cache
from pathlib import Path
from typing import Self
from urllib.parse import urlsplit

from pydantic import field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL

ALLOWED_SHARD_DATABASES = frozenset({"coupon_db_0", "coupon_db_1"})
REQUIRED_DB_SHARD_COUNT = 2
REQUIRED_TABLE_SHARDS_PER_DB = 4


class Settings(BaseSettings):
    """Runtime settings for Coupon Hub."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Application
    app_env: str = "development"
    app_host: str = "127.0.0.1"
    app_port: int = 8001
    shop_public_url: str | None = None

    # Cloud MySQL 8.4 LTS (split fields so special characters in password stay safe)
    db_host: str = "127.0.0.1"
    db_port: int = 3306
    db_user: str = "root"
    db_password: str = ""
    db_use_ssl: bool = False
    db_shard_prefix: str = "coupon_db"
    db_shard_count: int = 2
    table_shards_per_db: int = 4

    # WSL Redis (Lua + idempotency + ARQ)
    redis_host: str = "127.0.0.1"
    redis_port: int = 6379
    redis_db: int = 0
    redis_password: str = ""

    # Snowflake
    snowflake_datacenter_id: int = 1
    snowflake_worker_id: int = 1

    # Streaming Excel
    excel_batch_size: int = 1000
    excel_upload_dir: Path = Path("./data/uploads")
    excel_max_file_size_mb: int = 200

    @field_validator("db_shard_prefix")
    @classmethod
    def validate_shard_prefix(cls, value: str) -> str:
        if value != "coupon_db":
            raise ValueError("db_shard_prefix must remain 'coupon_db'")
        return value

    @field_validator("db_shard_count")
    @classmethod
    def validate_db_shard_count(cls, value: int) -> int:
        if value != REQUIRED_DB_SHARD_COUNT:
            raise ValueError("db_shard_count must remain 2 for the fixed cloud DB topology")
        return value

    @field_validator("table_shards_per_db")
    @classmethod
    def validate_table_shards_per_db(cls, value: int) -> int:
        if value != REQUIRED_TABLE_SHARDS_PER_DB:
            raise ValueError("table_shards_per_db must remain 4 for the fixed cloud DB topology")
        return value

    @field_validator("excel_batch_size", "excel_max_file_size_mb")
    @classmethod
    def validate_positive_limit(cls, value: int) -> int:
        if value <= 0:
            raise ValueError("Excel limits must be positive")
        return value

    @field_validator("shop_public_url", mode="before")
    @classmethod
    def validate_shop_public_url(cls, value: object) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str):
            raise ValueError("shop_public_url must be a string")
        if any(ord(char) < 32 or ord(char) == 127 for char in value):
            raise ValueError("shop_public_url must not contain control characters")
        normalized = value.strip()
        if not normalized:
            return None
        try:
            parsed = urlsplit(normalized)
        except ValueError as exc:
            raise ValueError("shop_public_url is not a valid URL") from exc
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError("shop_public_url must use http:// or https://")
        return normalized.rstrip("/")

    @model_validator(mode="after")
    def validate_fixed_topology(self) -> Self:
        expected = {f"coupon_db_{idx}" for idx in range(REQUIRED_DB_SHARD_COUNT)}
        actual = {self.shard_db_name(idx) for idx in range(self.db_shard_count)}
        if actual != ALLOWED_SHARD_DATABASES or actual != expected:
            raise ValueError("only coupon_db_0 and coupon_db_1 may be targeted")
        return self

    @property
    def total_shards(self) -> int:
        return self.db_shard_count * self.table_shards_per_db

    def shard_db_name(self, db_idx: int) -> str:
        if not 0 <= db_idx < REQUIRED_DB_SHARD_COUNT:
            raise ValueError("db_idx must be 0 or 1")
        return f"{self.db_shard_prefix}_{db_idx}"

    def build_mysql_url(self, db_name: str | None = None) -> URL:
        """Build an asyncmy SQLAlchemy URL safely without string interpolation."""
        if db_name is not None and db_name not in ALLOWED_SHARD_DATABASES:
            raise ValueError("only coupon_db_0 and coupon_db_1 may be targeted")
        return URL.create(
            drivername="mysql+asyncmy",
            username=self.db_user,
            password=self.db_password,
            host=self.db_host,
            port=self.db_port,
            database=db_name,
            query={"charset": "utf8mb4"},
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached singleton settings instance."""
    return Settings()
