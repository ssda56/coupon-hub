"""Typed application settings loaded from `.env` via pydantic-settings."""

from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL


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

    @property
    def total_shards(self) -> int:
        return self.db_shard_count * self.table_shards_per_db

    def shard_db_name(self, db_idx: int) -> str:
        return f"{self.db_shard_prefix}_{db_idx}"

    def build_mysql_url(self, db_name: str | None = None) -> URL:
        """Build an asyncmy SQLAlchemy URL safely without string interpolation."""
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
