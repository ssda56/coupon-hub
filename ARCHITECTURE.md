# ARCHITECTURE.md

## 1. Overview & Minimal Stack

`coupon-hub` is a Python high-concurrency coupon distribution and claiming backend covering 5 core backend engineering highlights with minimal local software installation:

- **Web / Async Runtime**: Python 3.12, FastAPI, Uvicorn, Pydantic v2, `uv`
- **Database**: Existing Hong Kong Cloud **MySQL 8.4 LTS** (`asyncmy` + SQLAlchemy 2.0 Async, `InnoDB`, `utf8mb4_0900_ai_ci`) with **2 physical DBs × 4 physical tables = 8 shards** (`coupon_db_0`, `coupon_db_1`)
- **Cache / Lock / Lua / Queue**: Single lightweight **WSL Redis** (`redis.asyncio` + `ARQ`)
- **Visualization**: Zero-build single-page dashboard (`web/index.html`, Tailwind CDN + ECharts CDN)

## 2. Five Core Highlights

1. **Chain of Responsibility (`app/domain/validation_chain.py`)**: Ordered handlers (`NotNullParamHandler` -> `BasicRuleHandler` -> `TimeWindowHandler` -> `StockAndLimitHandler`) validate coupon template creation and emit a per-node trace for UI display.
2. **Unified `@idempotent` Decorator (`app/core/idempotent.py`)**: Redis `SET NX EX` state machine (`PROCESSING:<token>` -> `DONE`) with owner-checked Lua release/transition, protecting both merchant API creation (`IdempotentScene.API`) and ARQ message consumption (`IdempotentScene.MQ`).
3. **Application-Layer Sharding (`app/core/sharding.py` + `app/core/snowflake.py`)**:
   - Formula: `slot = shard_key % 8`, `db_idx = slot // 4`, `table_idx = slot % 4` (avoids even/odd skew).
   - `t_coupon_template_{0..3}` sharded by `shop_number`; `t_user_coupon_{0..3}` sharded by `user_id` with unique key `uk_user_tpl_src_seq(user_id, template_id, source, claim_seq)` so self-claim and merchant batch push cannot silently suppress each other.
   - `t_coupon_task` lives in `coupon_db_0` as non-sharded task metadata.
4. **O(1)-Memory Streaming Excel Push (`app/domain/excel_streamer.py`)**: Streams `.xlsx` rows in bounded batches (`EXCEL_BATCH_SIZE=1000`), dispatches deterministic ARQ batch jobs, groups writes per `(db_idx, table_idx)` shard for bulk `INSERT IGNORE`, and records peak RSS memory via `psutil`.
5. **Redis Lua Atomic Claim (`app/domain/lua/claim_coupon.lua`)**:
   - Keys: `coupon:tpl:meta:{id}` (Hash), `coupon:tpl:stock:{id}` (Int), `coupon:tpl:users:{id}` (Hash).
   - Single atomic `EVALSHA` validates window, user limit, and remaining stock, then decrements stock and increments user claimed count.
   - Return codes: `0=OK`, `1=TEMPLATE_NOT_FOUND`, `2=NOT_IN_VALID_WINDOW`, `3=SOLD_OUT`, `4=LIMIT_EXCEEDED`.
   - On `0=OK`, enqueues ARQ job `persist_user_coupon`; permanent failures run `rollback_coupon.lua`.

## 2.1 Shopping System TCC Integration

- `t_user_coupon_*` stores `order_id`, `locked_at`, and `used_at`; status `3=LOCKED` participates in a TCC lifecycle: `preview` → `lock` (try) → `redeem` (confirm) or `release` (cancel).
- Preview reads user coupons from one `user_id` shard, prefers Redis template rules, and on cache miss routes by the coupon row’s `shop_number` to exactly one template shard. `shop_number=0` is a platform-wide coupon that participates in previews for any shop; rule lookups always use the coupon row’s own `shop_number`.
- Lock/redeem/release use optimistic `UPDATE ... WHERE status=...` transitions and same-order idempotent retries. A five-minute ARQ cron releases locks older than 30 minutes across all eight shards.
- `sdk/coupon_sdk` is an independent async client with only `httpx` and `pydantic` runtime dependencies, deterministic idempotency keys, bounded retries, and string snowflake IDs.

## 2.2 User Coupon Center

- `/center` is a read-only shopping-facing coupon center; `/` remains the engineering dashboard.
- Template listings fan out across all eight template shards when unfiltered. A `shop_number` filter queries that shop’s shard plus the platform shard (`shop_number=0`), returning both platform-wide and shop-specific templates, then overlays live Redis stock and per-user claim counts.
- User coupon wallets route by `user_id` to one shard and attach template rules from Redis with single-shard DB fallback.

## 3. Implementation Phases

- **Phase 1**: Install WSL Redis, copy `.env.example` -> `.env`, run `uv run python scripts/init_sharded_db.py`.
- **Phase 2**: Implement DB persistence & `@idempotent` + Redis warmup in `TemplateService`.
- **Phase 3**: Implement `ClaimService`, `BatchPushService`, and ARQ worker tasks (`persist_user_coupon`, `persist_batch_push`).
- **Phase 4**: Wire interactive dashboard panels in `web/index.html` and run `scripts/bench_excel_1m.py` + `scripts/bench_claim_concurrency.py`.
