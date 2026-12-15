# Coupon Hub

Python 高并发优惠券分发与领取系统（求职精品后端项目）。基于 **FastAPI + 云 MySQL 8.4（2库×4表分片）+ WSL Redis（Lua + 幂等 + ARQ）+ 零构建可视化控制台**，在本地极简安装的前提下完整实现 5 大高并发与工程亮点：

1. **责任链模式**：优惠券模板参数分层校验（空参 → 规则 → 时间 → 库存），可视化展示链路轨迹。
2. **自定义 `@idempotent` 异步幂等装饰器**：基于 Redis 状态机 + Lua 安全释放，统一防护商家接口重复创建与 ARQ 消息重复消费。
3. **应用层分库分表路由 + 雪花 ID**：2 个物理库（`coupon_db_0` / `coupon_db_1`）× 每库 4 张分表 = 8 分片，避免奇偶倾斜。
4. **百万行 Excel 流式推送防 OOM**：O(1) 内存流式解析 + 分批投递 ARQ + 按分片聚合批量入库 + 实时 RSS 内存监控。
5. **Redis Lua 原子抢券**：单次原子脚本完成有效期校验、单人限领校验与库存扣减，彻底防超卖与重复领取，配合 ARQ 异步落库削峰。

## 快速开始

### 1. 安装依赖（使用 `uv`）

```powershell
cd d:\new\coupon-hub
uv sync
```

### 2. 配置环境变量

复制 `.env.example` 为 `.env`，填入你的香港云 MySQL 8.4 连接信息与 WSL Redis 地址（默认 `127.0.0.1:6379`）。

### 3. 启动 WSL Redis（本机唯一需新装的极简组件）

```bash
# 在 WSL 中执行一次安装
sudo apt update && sudo apt install -y redis-server
sudo service redis-server start
redis-cli ping  # 返回 PONG 即就绪
```

### 4. 初始化分库分表

```powershell
uv run python scripts/init_sharded_db.py
```

### 5. 启动 API 与 ARQ Worker

```powershell
# 终端 1：启动 FastAPI（包含可视化控制台 http://127.0.0.1:8001 与 Swagger /docs）
uv run uvicorn app.main:app --reload --port 8001

# 终端 2：启动 ARQ 异步落库 Worker
uv run arq app.worker.arq_worker.WorkerSettings
```

用户领券中心位于 `http://127.0.0.1:8001/center`；「返回商城」优先使用 URL 参数 `return_url`，否则读取 `SHOP_PUBLIC_URL`。

### 6. 压测脚本

```powershell
# 百万行 XLSX 流式解析：输出吞吐量、批次数与峰值 RSS
uv run python scripts/bench_excel_1m.py --rows 1000000 --batch-size 1000

# 离线并发抢券（不同用户）：fakeredis[lua] 验证库存守恒与入队数量
uv run python scripts/bench_claim_concurrency.py --embedded --unique-users --requests 1000 --concurrency 100 --stock 100

# 离线同人并发：验证单人限领 3 张与防重复
uv run python scripts/bench_claim_concurrency.py --embedded --requests 1000 --concurrency 100 --stock 100 --user-limit 3

# 在线并发抢测：对已创建的隔离模板执行，并可校验 Redis / MySQL 最终一致性
uv run python scripts/bench_claim_concurrency.py --base-url http://127.0.0.1:8001 --template-id 9001 --unique-users --requests 1000 --concurrency 100 --stock 100 --check-redis --check-mysql
```

在线压测请使用专门创建的测试模板和用户 ID 段，避免与真实业务数据混用。

### 7. 购物系统核销 SDK

`sdk/` 是可独立安装的轻量异步客户端，运行时仅依赖 `httpx` 与 `pydantic`：

```python
from coupon_sdk import AsyncCouponClient

async with AsyncCouponClient("http://127.0.0.1:8001", timeout=5, max_retries=2) as coupons:
    preview = await coupons.preview(user_id="10001", shop_number="20001", order_amount="99.50")
    if preview.best_coupon_id:
        await coupons.lock(
            user_id="10001",
            coupon_id=preview.best_coupon_id,
            order_id="9007199254740993",
            order_amount="99.50",
        )
        await coupons.redeem("10001", preview.best_coupon_id, "9007199254740993")
```

也可显式创建客户端，并在 FastAPI lifespan 结束时调用 `await client.aclose()`。

## 校验命令

```powershell
uv run ruff check .
uv run ruff format --check .
uv run mypy app
uv run pytest tests/unit -q
```
