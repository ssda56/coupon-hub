# AGENTS.md

Standing operating orders for AI coding assistants in `coupon-hub`. Keep changes scoped, preserve unrelated work, and load supporting docs only as needed:

- [README.md](README.md): project scope, minimal local setup (Cloud MySQL 8.4 + WSL Redis), and run commands.
- [ARCHITECTURE.md](ARCHITECTURE.md): system design, Java-to-Python mapping of the 5 core highlights, sharding math, Redis key/Lua contracts, and dashboard spec.

## Before Editing

1. Run `git status --short` and preserve unrelated working-tree changes.
2. Read the owning module before editing; use targeted searches instead of dumping the entire repository.
3. Keep scope strictly aligned with the **Core 5 Highlights + Visualization Dashboard** (do not add unrelated e-commerce modules like payment/order checkout unless explicitly requested).

## Local Environment Baseline

- **Host OS & Shell**: Windows with PowerShell 7 (`pwsh.exe`) as primary agent shell and Windows PowerShell 5.1 as fallback. Write verification commands as standalone lines (avoid POSIX-only syntax like `export`, `rm -rf`, `cat <<'EOF'`).
- **Python & `uv`**: Target Python `3.12` (`requires-python = ">=3.12,<3.13"`). Always invoke tools via `uv run ...` rather than bare `python`, `py`, or `pip`.
- **Minimal Infrastructure Policy**: Zero Docker, zero RocketMQ, zero ShardingSphere proxy. Development uses the existing **Hong Kong Cloud MySQL 8.4 LTS** (sharded logical databases `coupon_db_0`, `coupon_db_1`) plus a single lightweight **WSL Redis** instance (`127.0.0.1:6379`) serving cache, Lua scripts, idempotency locks, and the ARQ queue.
- **Git & Line Endings**: Enforce `LF` line endings via `.gitattributes` for all `.py`, `.lua`, `.sql`, `.md`, `.toml`, and `.html` files.

## Core Rules

- **Scope & reuse**: reuse the shared core primitives (`app/core/sharding.py`, `app/core/snowflake.py`, `app/core/idempotent.py`, `app/core/redis_client.py`, `app/domain/validation_chain.py`, `app/domain/excel_streamer.py`) instead of introducing parallel abstractions.
- **Structured logging & bounds**: use `structlog` (`app/core/logging.py`), never bare `print()` inside `app/`; enforce explicit timeouts, pool limits, and upload file size caps on all DB, Redis, and HTTP boundaries.
- **Secrets hygiene**: never hardcode MySQL/Redis passwords or real IPs in tracked files, tests, or docs—load all credentials via `app/core/config.py` (`pydantic-settings`) from `.env` using split `DB_*` fields + `URL.create()`, and keep `.env.example` synchronized.
- **Cloud DB safety**: ONLY touch `coupon_db_0` and `coupon_db_1`. Never read, alter, or drop unrelated schemas on the shared cloud MySQL instance (`rag_hub_*`, `qingdao_policy_*`, etc.).
- **One home per fact**: setup & usage -> `README.md`; architecture, sharding math & Lua contracts -> `ARCHITECTURE.md`; standing AI rules -> `AGENTS.md`.
- **Regression tests**: every change to sharding routing, validation chain, `@idempotent`, streaming Excel parsing, or Lua atomic claim logic must include targeted `pytest` coverage (unit tests must run offline via `fakeredis[lua]` without requiring live cloud DB or WSL Redis).

## Subsystem Constraints

- **Validation Chain (`app/domain/validation_chain.py`)**: keep handlers stateless, ordered by ascending `order`, and returning full `ValidationStepResult` traces for the dashboard. Add new rules by appending a handler rather than mutating existing ones.
- **Idempotency (`app/core/idempotent.py`)**: preserve the unified `@idempotent` decorator for both `API` (template creation dedup) and `MQ` (ARQ consumer dedup) scenes. Always release/transition keys via owner-token Lua scripts (`RELEASE_IF_OWNER_LUA`, `MARK_DONE_IF_OWNER_LUA`) so a slow worker never deletes another worker's lock.
- **Sharding Router (`app/core/sharding.py`)**: maintain `slot = shard_key % (db_count * tables_per_db)`, `db_idx = slot // tables_per_db`, `table_idx = slot % tables_per_db`. Never compute `db_idx` and `table_idx` by independent modulo against `shard_key`. Always use Snowflake IDs (`app/core/snowflake.py`) for `t_coupon_template` and `t_user_coupon` primary keys.
- **Streaming Excel (`app/domain/excel_streamer.py`)**: never load full `.xlsx` files into memory (`pandas.read_excel` or non-read-only `openpyxl` are forbidden). Always stream rows in bounded batches (`EXCEL_BATCH_SIZE`) and track peak RSS via `psutil`.
- **Atomic Claim & ARQ Worker (`app/domain/lua/`, `app/services/claim_service.py`, `app/worker/arq_worker.py`)**: all stock checks, user-limit checks, and decrements must happen atomically inside `claim_coupon.lua` (never check-then-act in Python). Persist user coupons asynchronously via ARQ with `@idempotent` + `INSERT IGNORE` (backed by `uk_user_tpl_src_seq(user_id, template_id, source, claim_seq)`), and roll back Redis via `rollback_coupon.lua` only when persistence is definitively absent.
- **Visualization Dashboard (`web/index.html`)**: zero-build single-page HTML using Tailwind CDN + ECharts CDN only (no `npm`, Vite, or SPA bundler). Never render untrusted strings via unescaped `innerHTML`.

## Verification

Run the narrowest check covering your change, then the full gate before handoff (run separately on PowerShell 5.1; `&&` requires PowerShell 7):

- Environment sync: `uv sync`
- Lint & format: `uv run ruff check .` and `uv run ruff format --check .`
- Type check: `uv run mypy app`
- Unit tests (offline): `uv run pytest tests/unit -q`
- Full gate (PowerShell 7): `uv run ruff check . && uv run ruff format --check . && uv run mypy app && uv run pytest -q`

Report explicitly if a relevant check cannot run; never silently skip it.
