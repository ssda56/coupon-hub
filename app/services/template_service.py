from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from sqlalchemy import text

from app.core.idempotent import IdempotentScene, idempotent
from app.core.logging import get_logger
from app.core.redis_client import RedisManager
from app.core.sharding import ShardingRouter
from app.core.snowflake import SnowflakeGenerator
from app.domain.schemas import (
    ClaimState,
    CouponType,
    TemplateCreateRequest,
    TemplateCreateResponse,
    TemplateSummaryResponse,
    ValidationStepResult,
)
from app.domain.validation_chain import TemplateValidationChain

logger = get_logger(__name__)
TEMPLATE_ID_KEY_PREFIX = "coupon:tpl:idempotency:"
TEMPLATE_RESULT_TTL_SECONDS = 86400
TEMPLATE_KEY_GRACE_SECONDS = 86400
MYSQL_TZ = timezone(timedelta(hours=8))


@dataclass(frozen=True, slots=True)
class TemplateRule:
    """Minimal template fields required by the redemption hot path."""

    template_id: int
    shop_number: int
    coupon_type: CouponType
    threshold_amount: Decimal
    discount_amount: Decimal
    discount_rate: Decimal | None
    valid_start_ts: int
    valid_end_ts: int
    limit_per_user: int
    status: int
    name: str = ""


class TemplateWarmupError(RuntimeError):
    """Raised when a committed template cannot be warmed in Redis."""


class TemplateService:
    """Coordinates template validation, sharded MySQL persistence, and Redis cache warmup."""

    def __init__(
        self,
        router: ShardingRouter,
        redis_manager: RedisManager,
        id_gen: SnowflakeGenerator,
        chain: TemplateValidationChain | None = None,
    ) -> None:
        self._router = router
        self._redis = redis_manager
        self._id_gen = id_gen
        self._chain = chain or TemplateValidationChain()

    async def create_template(
        self,
        req: TemplateCreateRequest,
        idempotency_key: str | None = None,
    ) -> TemplateCreateResponse:
        """Validate, persist into a sharded table, and warm the atomic-claim Redis keys."""
        trace = self._chain.execute(req)
        if idempotency_key:
            return await self._create_template_idempotent(req, idempotency_key, trace)
        return await self._create_template(req, idempotency_key=None, trace=trace)

    @idempotent(
        scene=IdempotentScene.API,
        key_builder=lambda _self, _req, idempotency_key, _trace: idempotency_key,
        redis_getter=lambda self, _req, _idempotency_key, _trace: self._redis.client,
        done_ttl=TEMPLATE_RESULT_TTL_SECONDS,
    )
    async def _create_template_idempotent(
        self,
        req: TemplateCreateRequest,
        idempotency_key: str,
        trace: list[ValidationStepResult],
    ) -> TemplateCreateResponse:
        return await self._create_template(req, idempotency_key, trace)

    async def _create_template(
        self,
        req: TemplateCreateRequest,
        idempotency_key: str | None,
        trace: list[ValidationStepResult],
    ) -> TemplateCreateResponse:
        template_id = await self._resolve_template_id(idempotency_key)
        target = self._router.route("t_coupon_template", req.shop_number)
        duplicate_clause = " ON DUPLICATE KEY UPDATE `id` = `id`" if idempotency_key else ""
        insert_sql = (
            f"INSERT INTO `{target.table_name}` "
            "(`id`, `shop_number`, `name`, `coupon_type`, `threshold_amount`, "
            "`discount_amount`, `discount_rate`, `stock`, `limit_per_user`, "
            "`valid_start_time`, `valid_end_time`, `status`) "
            "VALUES (:id, :shop_number, :name, :coupon_type, :threshold_amount, "
            ":discount_amount, :discount_rate, :stock, :limit_per_user, "
            f":valid_start_time, :valid_end_time, :status){duplicate_clause}"
        )
        async with self._router.session(target.db_idx) as session:
            await session.execute(
                text(insert_sql),
                {
                    "id": template_id,
                    "shop_number": req.shop_number,
                    "name": req.name.strip(),
                    "coupon_type": int(req.coupon_type),
                    "threshold_amount": req.threshold_amount,
                    "discount_amount": req.discount_amount,
                    "discount_rate": req.discount_rate,
                    "stock": req.stock,
                    "limit_per_user": req.limit_per_user,
                    "valid_start_time": _mysql_datetime(req.valid_start_time),
                    "valid_end_time": _mysql_datetime(req.valid_end_time),
                    "status": 1,
                },
            )
            await session.commit()

        await self._warmup_template(template_id, req)
        logger.info(
            "template_created",
            template_id=template_id,
            shop_number=req.shop_number,
            shard_db=target.db_name,
            shard_table=target.table_name,
        )
        return TemplateCreateResponse(
            template_id=str(template_id),
            shop_number=req.shop_number,
            shard_db=target.db_name,
            shard_table=target.table_name,
            validation_trace=trace,
        )

    async def _resolve_template_id(self, idempotency_key: str | None) -> int:
        generated_id = self._id_gen.next_id()
        if not idempotency_key:
            return generated_id

        reservation_key = f"{TEMPLATE_ID_KEY_PREFIX}{idempotency_key}"
        acquired = await self._redis.client.set(
            reservation_key, generated_id, nx=True, ex=TEMPLATE_RESULT_TTL_SECONDS
        )
        if acquired:
            return generated_id

        reserved_id = await self._redis.client.get(reservation_key)
        if reserved_id is None:
            raise TemplateWarmupError("idempotent template ID reservation expired unexpectedly")
        return int(reserved_id)

    async def _warmup_template(self, template_id: int, req: TemplateCreateRequest) -> None:
        meta_key = f"coupon:tpl:meta:{template_id}"
        stock_key = f"coupon:tpl:stock:{template_id}"
        valid_start_ts = _unix_timestamp(req.valid_start_time)
        valid_end_ts = _unix_timestamp(req.valid_end_time)
        ttl_seconds = max(valid_end_ts - int(time.time()) + TEMPLATE_KEY_GRACE_SECONDS, 3600)
        mapping = {
            "template_id": str(template_id),
            "shop_number": str(req.shop_number),
            "name": req.name.strip(),
            "coupon_type": str(int(req.coupon_type)),
            "threshold_amount": str(req.threshold_amount),
            "discount_amount": str(req.discount_amount),
            "discount_rate": str(req.discount_rate) if req.discount_rate is not None else "",
            "valid_start_ts": str(valid_start_ts),
            "valid_end_ts": str(valid_end_ts),
            "limit_per_user": str(req.limit_per_user),
            "status": "1",
        }
        try:
            pipeline = self._redis.client.pipeline(transaction=True)
            pipeline.hset(meta_key, mapping=mapping)
            pipeline.expire(meta_key, ttl_seconds)
            pipeline.set(stock_key, req.stock, ex=ttl_seconds)
            await pipeline.execute()
        except Exception as exc:
            raise TemplateWarmupError(f"failed to warm template {template_id} in Redis") from exc

    async def list_templates(
        self,
        shop_number: int | None = None,
        user_id: int | None = None,
        active_only: bool = True,
    ) -> list[TemplateSummaryResponse]:
        """List template summaries with live Redis stock and per-user claim counts."""
        targets = self._template_list_targets(shop_number)
        targets_by_db: dict[int, list[Any]] = {}
        for target in targets:
            targets_by_db.setdefault(target.db_idx, []).append(target)
        row_groups = await asyncio.gather(
            *(
                self._fetch_db_template_rows(db_idx, db_targets, shop_number, active_only)
                for db_idx, db_targets in targets_by_db.items()
            )
        )
        rows = [dict(row) for group in row_groups for row in group]
        if not rows:
            return []

        stock_values: list[str | None] = [None] * len(rows)
        try:
            stock_keys = [f"coupon:tpl:stock:{row_id}" for row in rows for row_id in [row["id"]]]
            stock_values = await self._redis.client.mget(stock_keys)
        except Exception:
            logger.exception("template_stock_cache_read_failed")

        claimed_values: list[str | None] = [None] * len(rows)
        if user_id is not None:
            try:
                pipeline = self._redis.client.pipeline(transaction=False)
                for row in rows:
                    row_id = row["id"]
                    pipeline.hget(f"coupon:tpl:users:{row_id}", str(user_id))
                claimed_values = await pipeline.execute()
            except Exception:
                logger.exception("template_claimed_count_cache_read_failed", user_id=user_id)

        now_ts = int(time.time())
        summaries: list[TemplateSummaryResponse] = []
        for index, row in enumerate(rows):
            total_stock = int(row["stock"])
            remaining_stock = _redis_int(stock_values[index], total_stock)
            claimed_count = _redis_int(claimed_values[index], 0)
            valid_start_ts = _mysql_datetime_to_unix(row["valid_start_time"])
            valid_end_ts = _mysql_datetime_to_unix(row["valid_end_time"])
            summaries.append(
                TemplateSummaryResponse(
                    template_id=str(row["id"]),
                    shop_number=str(row["shop_number"]),
                    name=str(row["name"]),
                    coupon_type=CouponType(int(row["coupon_type"])),
                    threshold_amount=Decimal(row["threshold_amount"]),
                    discount_amount=Decimal(row["discount_amount"]),
                    discount_rate=(
                        Decimal(row["discount_rate"]) if row["discount_rate"] is not None else None
                    ),
                    total_stock=total_stock,
                    remaining_stock=remaining_stock,
                    limit_per_user=int(row["limit_per_user"]),
                    claimed_count=claimed_count,
                    valid_start_time=_mysql_datetime_with_tz(row["valid_start_time"]),
                    valid_end_time=_mysql_datetime_with_tz(row["valid_end_time"]),
                    status=int(row["status"]),
                    claim_state=_claim_state(
                        status=int(row["status"]),
                        valid_start_ts=valid_start_ts,
                        valid_end_ts=valid_end_ts,
                        remaining_stock=remaining_stock,
                        claimed_count=claimed_count,
                        limit_per_user=int(row["limit_per_user"]),
                        now_ts=now_ts,
                    ),
                )
            )
        state_rank = {
            "AVAILABLE": 0,
            "UPCOMING": 1,
            "LIMIT_REACHED": 2,
            "SOLD_OUT": 3,
            "ENDED": 4,
            "DISABLED": 5,
        }
        return sorted(
            summaries,
            key=lambda item: (
                state_rank[item.claim_state],
                int(item.shop_number),
                -int(item.template_id),
            ),
        )

    def _template_list_targets(self, shop_number: int | None) -> list[Any]:
        """Resolve shards for all templates, or for a shop plus platform-wide templates."""
        if shop_number is None:
            return self._router.all_targets("t_coupon_template")

        shard_keys = (shop_number,) if shop_number == 0 else (shop_number, 0)
        targets: list[Any] = []
        seen_slots: set[int] = set()
        for shard_key in shard_keys:
            target = self._router.route("t_coupon_template", shard_key)
            if target.slot in seen_slots:
                continue
            seen_slots.add(target.slot)
            targets.append(target)
        return targets

    async def _fetch_db_template_rows(
        self,
        db_idx: int,
        targets: list[Any],
        shop_number: int | None,
        active_only: bool,
    ) -> list[dict[str, Any]]:
        """Query all target tables within one physical DB over a single pooled session."""
        filters = ["`status` = 1"] if active_only else []
        params: dict[str, Any] = {}
        if shop_number is not None:
            if shop_number == 0:
                filters.append("`shop_number` = :shop_number")
            else:
                filters.append("`shop_number` IN (0, :shop_number)")
            params["shop_number"] = shop_number
        where_clause = f" WHERE {' AND '.join(filters)}" if filters else ""
        rows: list[dict[str, Any]] = []
        async with self._router.session(db_idx) as session:
            for target in targets:
                result = await session.execute(
                    text(
                        f"SELECT `id`, `name`, `shop_number`, `coupon_type`, `threshold_amount`, "
                        f"`discount_amount`, `discount_rate`, `stock`, `limit_per_user`, "
                        f"`valid_start_time`, `valid_end_time`, `status` "
                        f"FROM `{target.table_name}`{where_clause} "
                        "ORDER BY `shop_number` ASC, `id` DESC"
                    ),
                    params,
                )
                rows.extend(dict(row) for row in result.mappings().all())
        return rows

    async def get_rule(self, template_id: int, shop_number: int) -> TemplateRule | None:
        """Read rules from Redis, falling back to exactly one template shard on a miss."""
        meta_key = f"coupon:tpl:meta:{template_id}"
        cached = await self._redis.client.hmget(
            meta_key,
            [
                "shop_number",
                "coupon_type",
                "threshold_amount",
                "discount_amount",
                "discount_rate",
                "valid_start_ts",
                "valid_end_ts",
                "limit_per_user",
                "status",
                "name",
            ],
        )  # type: ignore[misc]
        if (
            cached
            and cached[0] is not None
            and int(cached[0]) == shop_number
            and cached[9] is not None
        ):
            try:
                rule = TemplateRule(
                    template_id=template_id,
                    shop_number=shop_number,
                    coupon_type=CouponType(int(cached[1])),
                    threshold_amount=Decimal(str(cached[2])),
                    discount_amount=Decimal(str(cached[3])),
                    discount_rate=Decimal(str(cached[4])) if cached[4] else None,
                    valid_start_ts=int(cached[5]),
                    valid_end_ts=int(cached[6]),
                    limit_per_user=int(cached[7]),
                    status=int(cached[8]),
                    name=str(cached[9] or ""),
                )
                return rule
            except (ArithmeticError, TypeError, ValueError):
                logger.warning("template_rule_cache_invalid", template_id=template_id)

        target = self._router.route("t_coupon_template", shop_number)
        async with self._router.session(target.db_idx) as session:
            result = await session.execute(
                text(
                    f"SELECT `id`, `name`, `shop_number`, `coupon_type`, `threshold_amount`, "
                    f"`discount_amount`, `discount_rate`, `valid_start_time`, `valid_end_time`, "
                    "`limit_per_user`, "
                    "`status` "
                    f"FROM `{target.table_name}` WHERE `id` = :id LIMIT 1"
                ),
                {"id": template_id},
            )
            row = result.mappings().one_or_none()
        if row is None:
            return None
        rule = TemplateRule(
            template_id=int(row["id"]),
            shop_number=int(row["shop_number"]),
            coupon_type=CouponType(int(row["coupon_type"])),
            threshold_amount=Decimal(row["threshold_amount"]),
            discount_amount=Decimal(row["discount_amount"]),
            discount_rate=(
                Decimal(row["discount_rate"]) if row["discount_rate"] is not None else None
            ),
            valid_start_ts=_mysql_datetime_to_unix(row["valid_start_time"]),
            valid_end_ts=_mysql_datetime_to_unix(row["valid_end_time"]),
            limit_per_user=int(row["limit_per_user"]),
            status=int(row["status"]),
            name=str(row["name"]),
        )
        await self._cache_rule(rule)
        return rule

    async def _cache_rule(self, rule: TemplateRule) -> None:
        meta_key = f"coupon:tpl:meta:{rule.template_id}"
        ttl_seconds = max(rule.valid_end_ts - int(time.time()) + TEMPLATE_KEY_GRACE_SECONDS, 3600)
        try:
            pipeline = self._redis.client.pipeline(transaction=True)
            pipeline.hset(
                meta_key,
                mapping={
                    "template_id": str(rule.template_id),
                    "shop_number": str(rule.shop_number),
                    "coupon_type": str(int(rule.coupon_type)),
                    "threshold_amount": str(rule.threshold_amount),
                    "discount_amount": str(rule.discount_amount),
                    "discount_rate": (
                        str(rule.discount_rate) if rule.discount_rate is not None else ""
                    ),
                    "valid_start_ts": str(rule.valid_start_ts),
                    "valid_end_ts": str(rule.valid_end_ts),
                    "limit_per_user": str(rule.limit_per_user),
                    "status": str(rule.status),
                    "name": rule.name,
                },
            )
            pipeline.expire(meta_key, ttl_seconds)
            await pipeline.execute()
        except Exception:
            logger.exception("template_rule_cache_write_failed", template_id=rule.template_id)


def _mysql_datetime(value: datetime) -> datetime:
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(MYSQL_TZ).replace(tzinfo=None)


def _unix_timestamp(value: datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return int(value.astimezone(UTC).timestamp())


def _mysql_datetime_to_unix(value: datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=MYSQL_TZ)
    return int(value.astimezone(UTC).timestamp())


def _mysql_datetime_with_tz(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=MYSQL_TZ)
    return value.astimezone(MYSQL_TZ)


def _redis_int(value: str | None, fallback: int) -> int:
    if value is None:
        return fallback
    try:
        return int(value)
    except (TypeError, ValueError):
        return fallback


def _claim_state(
    *,
    status: int,
    valid_start_ts: int,
    valid_end_ts: int,
    remaining_stock: int,
    claimed_count: int,
    limit_per_user: int,
    now_ts: int,
) -> ClaimState:
    if status != 1:
        return "DISABLED"
    if now_ts > valid_end_ts:
        return "ENDED"
    if now_ts < valid_start_ts:
        return "UPCOMING"
    if remaining_stock <= 0:
        return "SOLD_OUT"
    if claimed_count >= limit_per_user:
        return "LIMIT_REACHED"
    return "AVAILABLE"
