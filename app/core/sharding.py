"""Application-layer sharding router (2 physical DBs x 4 physical tables = 8 shards).

Routing invariant:
    slot = shard_key % (db_count * tables_per_db)
    db_idx = slot // tables_per_db
    table_idx = slot % tables_per_db

Never compute `db_idx = key % db_count` and `table_idx = key % tables_per_db`
independently, which causes even/odd skew and leaves half of the tables empty.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.core.config import Settings, get_settings


@dataclass(frozen=True, slots=True)
class ShardTarget:
    """Resolved physical database and table target for a shard key."""

    slot: int
    db_idx: int
    table_idx: int
    db_name: str
    table_name: str


class ShardingRouter:
    """Deterministic shard router + async engine pool manager."""

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings = settings or get_settings()
        self._engines: dict[int, AsyncEngine] = {}
        self._sessionmakers: dict[int, async_sessionmaker[AsyncSession]] = {}

    @property
    def db_count(self) -> int:
        return self._settings.db_shard_count

    @property
    def tables_per_db(self) -> int:
        return self._settings.table_shards_per_db

    @property
    def total_shards(self) -> int:
        return self.db_count * self.tables_per_db

    def route(self, logical_table: str, shard_key: int) -> ShardTarget:
        """Resolve `(logical_table, shard_key)` to a concrete physical DB and table."""
        if shard_key < 0:
            raise ValueError("shard_key must be non-negative")
        slot = shard_key % self.total_shards
        db_idx = slot // self.tables_per_db
        table_idx = slot % self.tables_per_db
        return ShardTarget(
            slot=slot,
            db_idx=db_idx,
            table_idx=table_idx,
            db_name=self._settings.shard_db_name(db_idx),
            table_name=f"{logical_table}_{table_idx}",
        )

    def all_targets(self, logical_table: str) -> list[ShardTarget]:
        """Enumerate all physical shard targets for fan-out inspection/metrics."""
        targets: list[ShardTarget] = []
        for db_idx in range(self.db_count):
            for table_idx in range(self.tables_per_db):
                targets.append(
                    ShardTarget(
                        slot=db_idx * self.tables_per_db + table_idx,
                        db_idx=db_idx,
                        table_idx=table_idx,
                        db_name=self._settings.shard_db_name(db_idx),
                        table_name=f"{logical_table}_{table_idx}",
                    )
                )
        return targets

    def get_engine(self, db_idx: int) -> AsyncEngine:
        """Lazily initialize and cache an async engine per physical shard DB."""
        if db_idx not in self._engines:
            url = self._settings.build_mysql_url(self._settings.shard_db_name(db_idx))
            self._engines[db_idx] = create_async_engine(
                url,
                pool_size=4,
                max_overflow=6,
                pool_pre_ping=True,
                pool_recycle=240,
                connect_args={
                    "connect_timeout": 10,
                    "init_command": "SET time_zone = '+08:00', wait_timeout = 300",
                },
            )
            self._sessionmakers[db_idx] = async_sessionmaker(
                self._engines[db_idx], expire_on_commit=False
            )
        return self._engines[db_idx]

    @asynccontextmanager
    async def session(self, db_idx: int) -> AsyncIterator[AsyncSession]:
        """Yield a transactional AsyncSession bound to the given shard database."""
        self.get_engine(db_idx)
        async with self._sessionmakers[db_idx]() as sess:
            yield sess

    async def close(self) -> None:
        """Dispose all cached shard engines cleanly on app shutdown."""
        for engine in self._engines.values():
            await engine.dispose()
        self._engines.clear()
        self._sessionmakers.clear()
