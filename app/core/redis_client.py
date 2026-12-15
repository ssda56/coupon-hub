"""Async Redis client manager and preloaded Lua script registry."""

import asyncio
from pathlib import Path
from typing import Any

import redis.asyncio as aioredis
from arq.connections import ArqRedis, RedisSettings, create_pool
from arq.jobs import Job

from app.core.config import Settings, get_settings

LUA_DIR = Path(__file__).resolve().parent.parent / "domain" / "lua"


def build_redis_settings(settings: Settings) -> RedisSettings:
    """Build bounded ARQ Redis settings from the shared application configuration."""
    return RedisSettings(
        host=settings.redis_host,
        port=settings.redis_port,
        database=settings.redis_db,
        password=settings.redis_password or None,
        conn_timeout=5,
        conn_retries=2,
        conn_retry_delay=1,
        max_connections=100,
    )


class RedisManager:
    """Manages the shared redis.asyncio client and registered Lua scripts."""

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings = settings or get_settings()
        self._client: aioredis.Redis | None = None
        self._arq_pool: ArqRedis | None = None
        self._arq_lock = asyncio.Lock()
        self._scripts: dict[str, Any] = {}

    @property
    def client(self) -> aioredis.Redis:
        if self._client is None:
            self._client = aioredis.Redis(
                host=self._settings.redis_host,
                port=self._settings.redis_port,
                db=self._settings.redis_db,
                password=self._settings.redis_password or None,
                decode_responses=True,
                socket_connect_timeout=5,
                socket_timeout=5,
                max_connections=100,
            )
        return self._client

    async def load_lua_scripts(self) -> None:
        """Register all `.lua` files under `app/domain/lua/` via SCRIPT LOAD."""
        for lua_file in sorted(LUA_DIR.glob("*.lua")):
            source = lua_file.read_text(encoding="utf-8")
            self._scripts[lua_file.stem] = self.client.register_script(source)

    def get_script(self, name: str) -> Any:
        """Return a registered Redis Script object by file stem."""
        if name not in self._scripts:
            raise KeyError(f"Lua script '{name}' is not loaded. Call load_lua_scripts() first.")
        return self._scripts[name]

    async def ping(self) -> bool:
        return bool(await self.client.ping())

    async def enqueue_job(self, function: str, *, job_id: str, **kwargs: Any) -> Job | None:
        """Enqueue an ARQ job with a deterministic ID for at-most-once scheduling."""
        if self._arq_pool is None:
            async with self._arq_lock:
                if self._arq_pool is None:
                    self._arq_pool = await create_pool(build_redis_settings(self._settings))
        return await self._arq_pool.enqueue_job(function, _job_id=job_id, **kwargs)

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None
        async with self._arq_lock:
            pool = self._arq_pool
            self._arq_pool = None
        if pool is not None:
            await pool.aclose()
        self._scripts.clear()
