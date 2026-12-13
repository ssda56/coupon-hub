"""REST API endpoints for templates, claims, streaming Excel pushes, and dashboard stats."""

from typing import Any

from fastapi import APIRouter, Header, HTTPException, Request

from app.domain.schemas import (
    ClaimCouponRequest,
    ClaimCouponResponse,
    TemplateCreateRequest,
    TemplateCreateResponse,
)
from app.domain.validation_chain import TemplateValidationError

router = APIRouter(prefix="/api/v1", tags=["coupon-hub"])


@router.get("/health")
async def health_check() -> dict[str, str]:
    """Liveness probe."""
    return {"status": "ok", "service": "coupon-hub"}


@router.post("/templates", response_model=TemplateCreateResponse)
async def create_template(
    req: TemplateCreateRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> TemplateCreateResponse:
    """Create a coupon template (ValidationChain + @idempotent + Sharding)."""
    svc = request.app.state.template_service
    try:
        return await svc.create_template(req, idempotency_key=idempotency_key)
    except TemplateValidationError as exc:
        raise HTTPException(
            status_code=422,
            detail={
                "failed_handler": exc.handler_name,
                "message": exc.message,
                "validation_trace": [step.model_dump() for step in exc.trace],
            },
        ) from exc


@router.post("/coupons/claim", response_model=ClaimCouponResponse)
async def claim_coupon(req: ClaimCouponRequest, request: Request) -> ClaimCouponResponse:
    """Claim a coupon via atomic Redis Lua + async ARQ persistence."""
    svc = request.app.state.claim_service
    try:
        return await svc.claim(req)
    except NotImplementedError as exc:
        raise HTTPException(status_code=501, detail=str(exc)) from exc


@router.get("/dashboard/shards")
async def get_shard_distribution(request: Request) -> dict[str, Any]:
    """Return logical-to-physical shard layout (2 DBs x 4 tables = 8 shards).

    TODO(phase-4): Query live row counts across `coupon_db_0..1` for ECharts visualization.
    """
    shard_router = request.app.state.sharding_router
    return {
        "db_count": shard_router.db_count,
        "tables_per_db": shard_router.tables_per_db,
        "total_shards": shard_router.total_shards,
        "template_shards": [
            {"slot": t.slot, "db": t.db_name, "table": t.table_name, "rows": 0}
            for t in shard_router.all_targets("t_coupon_template")
        ],
        "user_coupon_shards": [
            {"slot": t.slot, "db": t.db_name, "table": t.table_name, "rows": 0}
            for t in shard_router.all_targets("t_user_coupon")
        ],
    }
