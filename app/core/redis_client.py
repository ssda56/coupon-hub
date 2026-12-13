"""Async Redis client manager and preloaded Lua script registry."""

from pathlib import Path

import redis.asyncio as aioredis

from app.core.config import Settings, get_settings

LUA_DIR = Path(__file__).resolve().parent.parent / "domain" / "lua"


class RedisManager:
    """Manages the shared redis.asyncio client and registered Lua scripts."""

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings = settings or get_settings()
        self._client: aioredis.Redis | None = None
        self._scripts: dict[str, object] = {}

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

    def get_script(self, name: str) -> object:
        """Return a registered Redis Script object by file stem."""
        if name not in self._scripts:
            raise KeyError(f"Lua script '{name}' is not loaded. Call load_lua_scripts() first.")
        return self._scripts[name]

    async def ping(self) -> bool:
        return bool(await self.client.ping())

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None
        self._scripts.clear()
