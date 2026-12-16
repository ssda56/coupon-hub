"""REST API endpoints for templates, claims, streaming Excel pushes, and dashboard stats."""

import asyncio
from pathlib import Path
from typing import Annotated, Any
from uuid import uuid4

from fastapi import APIRouter, File, Form, Header, HTTPException, Query, Request, UploadFile
from fastapi import Path as ApiPath
from sqlalchemy import text

from app.core.idempotent import IdempotencyConflictError
from app.domain.schemas import (
    BatchPushTaskStatus,
    CenterConfigResponse,
    ClaimCouponRequest,
    ClaimCouponResponse,
    CouponActionRequest,
    CouponActionResponse,
    CouponLockRequest,
    CouponPreviewRequest,
    CouponPreviewResponse,
    TemplateCreateRequest,
    TemplateCreateResponse,
    TemplateSummaryResponse,
    UserCouponItemResponse,
)
from app.domain.validation_chain import TemplateValidationError
from app.services.batch_push_service import BatchPushError
from app.services.claim_service import ClaimPersistenceError
from app.services.redemption_service import CouponConflictError
from app.services.template_service import TemplateWarmupError

router = APIRouter(prefix="/api/v1", tags=["coupon-hub"])
POSITIVE_ID_PATTERN = r"^[1-9][0-9]*$"
NON_NEGATIVE_ID_PATTERN = r"^(0|[1-9][0-9]*)$"


@router.get("/health")
async def health_check() -> dict[str, str]:
    """Liveness probe."""
    return {"status": "ok", "service": "coupon-hub"}


@router.get("/center/config", response_model=CenterConfigResponse)
async def get_center_config(request: Request) -> CenterConfigResponse:
    return CenterConfigResponse(shop_public_url=request.app.state.settings.shop_public_url)


@router.get("/templates", response_model=list[TemplateSummaryResponse])
async def list_templates(
    request: Request,
    shop_number: Annotated[str | None, Query(pattern=NON_NEGATIVE_ID_PATTERN)] = None,
    user_id: Annotated[str | None, Query(pattern=POSITIVE_ID_PATTERN)] = None,
    active_only: bool = True,
) -> list[TemplateSummaryResponse]:
    return await request.app.state.template_service.list_templates(
        shop_number=int(shop_number) if shop_number is not None else None,
        user_id=int(user_id) if user_id is not None else None,
        active_only=active_only,
    )


@router.get("/users/{user_id}/coupons", response_model=list[UserCouponItemResponse])
async def list_user_coupons(
    request: Request,
    user_id: Annotated[str, ApiPath(pattern=POSITIVE_ID_PATTERN)],
    shop_number: Annotated[str | None, Query(pattern=NON_NEGATIVE_ID_PATTERN)] = None,
) -> list[UserCouponItemResponse]:
    return await request.app.state.redemption_service.list_user_coupons(
        int(user_id),
        shop_number=int(shop_number) if shop_number is not None else None,
    )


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
    except IdempotencyConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except TemplateWarmupError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.post("/coupons/claim", response_model=ClaimCouponResponse)
async def claim_coupon(req: ClaimCouponRequest, request: Request) -> ClaimCouponResponse:
    """Claim a coupon via atomic Redis Lua + async ARQ persistence."""
    svc = request.app.state.claim_service
    try:
        return await svc.claim(req)
    except ClaimPersistenceError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.post("/coupons/preview", response_model=CouponPreviewResponse)
async def preview_coupons(req: CouponPreviewRequest, request: Request) -> CouponPreviewResponse:
    return await request.app.state.redemption_service.preview(req)


@router.post("/coupons/lock", response_model=CouponActionResponse)
async def lock_coupon(req: CouponLockRequest, request: Request) -> CouponActionResponse:
    try:
        return await request.app.state.redemption_service.lock(req)
    except CouponConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/coupons/redeem", response_model=CouponActionResponse)
async def redeem_coupon(req: CouponActionRequest, request: Request) -> CouponActionResponse:
    try:
        return await request.app.state.redemption_service.redeem(req)
    except CouponConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/coupons/release", response_model=CouponActionResponse)
async def release_coupon(req: CouponActionRequest, request: Request) -> CouponActionResponse:
    try:
        return await request.app.state.redemption_service.release(req)
    except CouponConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/batch-pushes", response_model=BatchPushTaskStatus, status_code=202)
async def create_batch_push(
    request: Request,
    template_id: Annotated[str, Form(pattern=POSITIVE_ID_PATTERN)],
    file: Annotated[UploadFile, File()],
) -> BatchPushTaskStatus:
    """Accept a size-bounded XLSX upload and stream it into deterministic ARQ batches."""
    if Path(file.filename or "").suffix.lower() != ".xlsx":
        raise HTTPException(status_code=422, detail="only .xlsx files are supported")
    settings = request.app.state.settings
    max_bytes = settings.excel_max_file_size_mb * 1024 * 1024
    upload_dir = settings.excel_upload_dir
    upload_dir.mkdir(parents=True, exist_ok=True)
    stored_path = upload_dir / f"{uuid4().hex}.xlsx"
    total_bytes = 0
    try:
        with stored_path.open("wb") as buffer:
            while chunk := await file.read(1024 * 1024):
                total_bytes += len(chunk)
                if total_bytes > max_bytes:
                    raise HTTPException(status_code=413, detail="Excel file exceeds upload limit")
                buffer.write(chunk)
        return await request.app.state.batch_push_service.submit_excel_push(
            template_id, stored_path
        )
    except BatchPushError as exc:
        stored_path.unlink(missing_ok=True)
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except Exception:
        stored_path.unlink(missing_ok=True)
        raise
    finally:
        await file.close()


@router.get("/batch-pushes/{task_id}", response_model=BatchPushTaskStatus)
async def get_batch_push(
    task_id: Annotated[str, ApiPath(pattern=POSITIVE_ID_PATTERN)], request: Request
) -> BatchPushTaskStatus:
    """Return streaming/enqueue/persistence progress for a batch push task."""
    status = await request.app.state.batch_push_service.get_task_status(task_id)
    if status is None:
        raise HTTPException(status_code=404, detail="batch push task not found")
    return status


@router.get("/dashboard/shards")
async def get_shard_distribution(request: Request) -> dict[str, Any]:
    """Return live row counts for every approved physical shard."""
    shard_router = request.app.state.sharding_router
    template_shards, user_coupon_shards = await asyncio.gather(
        _count_shard_rows(shard_router, "t_coupon_template"),
        _count_shard_rows(shard_router, "t_user_coupon"),
    )
    return {
        "db_count": shard_router.db_count,
        "tables_per_db": shard_router.tables_per_db,
        "total_shards": shard_router.total_shards,
        "template_shards": template_shards,
        "user_coupon_shards": user_coupon_shards,
    }


async def _count_shard_rows(shard_router: Any, logical_table: str) -> list[dict[str, Any]]:
    targets = shard_router.all_targets(logical_table)
    targets_by_db: dict[int, list[Any]] = {}
    for target in targets:
        targets_by_db.setdefault(target.db_idx, []).append(target)

    async def count_db(db_idx: int, db_targets: list[Any]) -> dict[int, int]:
        counts: dict[int, int] = {}
        async with shard_router.session(db_idx) as session:
            for target in db_targets:
                result = await session.execute(text(f"SELECT COUNT(*) FROM `{target.table_name}`"))
                counts[target.slot] = int(result.scalar_one())
        return counts

    db_counts = await asyncio.gather(
        *(count_db(db_idx, db_targets) for db_idx, db_targets in targets_by_db.items())
    )
    merged: dict[int, int] = {}
    for counts in db_counts:
        merged.update(counts)
    return [
        {
            "slot": target.slot,
            "db": target.db_name,
            "table": target.table_name,
            "rows": merged[target.slot],
        }
        for target in targets
    ]
