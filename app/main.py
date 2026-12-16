"""FastAPI application entrypoint and lifespan manager."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.api.routes import router as api_router
from app.core.config import get_settings
from app.core.logging import configure_logging, get_logger
from app.core.redis_client import RedisManager
from app.core.sharding import ShardingRouter
from app.core.snowflake import SnowflakeGenerator
from app.services.batch_push_service import BatchPushService
from app.services.claim_service import ClaimService
from app.services.redemption_service import RedemptionService
from app.services.template_service import TemplateService

logger = get_logger(__name__)
WEB_DIR = Path(__file__).resolve().parent.parent / "web"


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Initialize shared routers, services, and cleanup handles."""
    configure_logging()
    settings = get_settings()

    sharding_router = ShardingRouter(settings)
    redis_manager = RedisManager(settings)
    await redis_manager.load_lua_scripts()
    id_gen = SnowflakeGenerator(
        datacenter_id=settings.snowflake_datacenter_id,
        worker_id=settings.snowflake_worker_id,
    )

    app.state.settings = settings
    app.state.sharding_router = sharding_router
    app.state.redis_manager = redis_manager
    app.state.template_service = TemplateService(sharding_router, redis_manager, id_gen)
    app.state.redemption_service = RedemptionService(sharding_router, app.state.template_service)
    app.state.claim_service = ClaimService(sharding_router, redis_manager)
    app.state.batch_push_service = BatchPushService(sharding_router, redis_manager, id_gen)

    logger.info("coupon_hub_started", env=settings.app_env, total_shards=settings.total_shards)
    yield

    await app.state.batch_push_service.close()
    await sharding_router.close()
    await redis_manager.close()
    logger.info("coupon_hub_stopped")


def create_app() -> FastAPI:
    app = FastAPI(
        title="Coupon Hub",
        version="0.1.0",
        description=(
            "High-concurrency Python Coupon System (Sharding + Redis Lua + ARQ + Streaming Excel)"
        ),
        lifespan=lifespan,
    )
    app.include_router(api_router)

    if WEB_DIR.exists():
        app.mount("/static", StaticFiles(directory=WEB_DIR), name="static")

        @app.get("/", include_in_schema=False)
        async def dashboard_index() -> FileResponse:
            return FileResponse(WEB_DIR / "index.html")

        @app.get("/center", include_in_schema=False)
        async def coupon_center_index() -> FileResponse:
            return FileResponse(
                WEB_DIR / "center.html",
                headers={"Cache-Control": "no-cache"},
            )

    return app


app = create_app()
