"""Million-row streaming Excel batch push service."""

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from typing import cast

import psutil
from sqlalchemy import text

from app.core.config import Settings, get_settings
from app.core.logging import get_logger
from app.core.redis_client import RedisManager
from app.core.sharding import ShardingRouter
from app.core.snowflake import SnowflakeGenerator
from app.domain.excel_streamer import ExcelPushRecord, StreamingExcelReader
from app.domain.schemas import BatchPushTaskStatus

logger = get_logger(__name__)


class BatchPushError(RuntimeError):
    """Raised when an Excel push cannot be validated or scheduled."""


class BatchPushService:
    """Streams uploaded Excel files in background tasks with bounded memory."""

    def __init__(
        self,
        router: ShardingRouter,
        redis_manager: RedisManager,
        id_gen: SnowflakeGenerator,
        reader: StreamingExcelReader | None = None,
        settings: Settings | None = None,
    ) -> None:
        self._router = router
        self._redis = redis_manager
        self._id_gen = id_gen
        self._settings = settings or get_settings()
        self._reader = reader or StreamingExcelReader(self._settings.excel_batch_size)
        self._process = psutil.Process()
        self._background_tasks: set[asyncio.Task[None]] = set()

    async def submit_excel_push(
        self, template_id: int | str, file_path: Path
    ) -> BatchPushTaskStatus:
        """Create task metadata and schedule non-blocking streaming in the background."""
        normalized_template_id = int(template_id)
        try:
            self._validate_file(file_path)
            shop_number_value = await self._redis.client.hget(  # type: ignore[misc]
                f"coupon:tpl:meta:{normalized_template_id}", "shop_number"
            )
            if shop_number_value is None:
                raise BatchPushError(
                    "template metadata is missing; create and warm the template first"
                )
            shop_number = int(shop_number_value)
            task_id = self._id_gen.next_id()
            await self._insert_task(task_id, normalized_template_id, shop_number, file_path.name)
            task = asyncio.create_task(
                self._process_task(task_id, normalized_template_id, shop_number, file_path)
            )
            self._background_tasks.add(task)
            task.add_done_callback(self._background_tasks.discard)
        except Exception:
            file_path.unlink(missing_ok=True)
            raise

        return BatchPushTaskStatus(
            task_id=str(task_id),
            template_id=str(normalized_template_id),
            status="PENDING",
        )

    async def _process_task(
        self, task_id: int, template_id: int, shop_number: int, file_path: Path
    ) -> None:
        total_rows = 0
        enqueued_rows = 0
        peak_rss_mb = self._peak_rss_mb()
        try:
            async for batch in self._iter_batches(file_path):
                total_rows += len(batch)
                peak_rss_mb = max(peak_rss_mb, self._peak_rss_mb())
                message_id = f"batch:{task_id}:{total_rows}"
                await self._redis.enqueue_job(
                    "persist_batch_push",
                    job_id=message_id,
                    message_id=message_id,
                    task_id=task_id,
                    template_id=template_id,
                    shop_number=shop_number,
                    user_ids=[record.user_id for record in batch],
                )
                enqueued_rows += len(batch)
                peak_rss_mb = max(peak_rss_mb, self._peak_rss_mb())
            await self._update_task(
                task_id,
                status="QUEUED",
                total_rows=total_rows,
                enqueued_rows=enqueued_rows,
                peak_rss_mb=peak_rss_mb,
                error_message=None,
            )
            logger.info(
                "batch_push_submitted",
                task_id=task_id,
                template_id=template_id,
                total_rows=total_rows,
                enqueued_rows=enqueued_rows,
                peak_rss_mb=peak_rss_mb,
            )
        except asyncio.CancelledError:
            await self._update_task(
                task_id,
                status="FAILED",
                total_rows=total_rows,
                enqueued_rows=enqueued_rows,
                peak_rss_mb=peak_rss_mb,
                error_message="task cancelled",
            )
            raise
        except Exception as exc:
            await self._update_task(
                task_id,
                status="FAILED",
                total_rows=total_rows,
                enqueued_rows=enqueued_rows,
                peak_rss_mb=peak_rss_mb,
                error_message=str(exc)[:2000],
            )
            logger.exception("batch_push_failed", task_id=task_id, template_id=template_id)
        finally:
            file_path.unlink(missing_ok=True)

    async def get_task_status(self, task_id: str) -> BatchPushTaskStatus | None:
        """Read the latest task progress from the non-sharded metadata table."""
        async with self._router.session(0) as session:
            result = await session.execute(
                text(
                    "SELECT `id`, `template_id`, `status`, `total_rows`, `enqueued_rows`, "
                    "`processed_rows`, `persisted_rows`, `peak_rss_mb` "
                    "FROM `t_coupon_task` WHERE `id` = :id"
                ),
                {"id": task_id},
            )
            row = result.mappings().one_or_none()
        if row is None:
            return None
        return BatchPushTaskStatus(
            task_id=str(row["id"]),
            template_id=str(row["template_id"]),
            status=str(row["status"]),
            total_rows=int(row["total_rows"]),
            enqueued_rows=int(row["enqueued_rows"]),
            processed_rows=int(row["processed_rows"]),
            persisted_rows=int(row["persisted_rows"]),
            peak_rss_mb=float(row["peak_rss_mb"]),
        )

    async def wait_for_tasks(self) -> None:
        """Wait for all scheduled streaming tasks; used by tests and graceful shutdown."""
        tasks = tuple(self._background_tasks)
        if tasks:
            await asyncio.gather(*tasks)

    async def close(self) -> None:
        """Finish background work before shared DB/Redis clients are closed."""
        await self.wait_for_tasks()

    def _validate_file(self, file_path: Path) -> None:
        if not file_path.is_file():
            raise BatchPushError("Excel file does not exist")
        if file_path.suffix.lower() != ".xlsx":
            raise BatchPushError("only .xlsx files are supported")
        max_bytes = self._settings.excel_max_file_size_mb * 1024 * 1024
        if file_path.stat().st_size > max_bytes:
            raise BatchPushError("Excel file exceeds the configured upload size limit")

    async def _iter_batches(self, file_path: Path) -> AsyncIterator[list[ExcelPushRecord]]:
        iterator = iter(self._reader.iter_batches(file_path))
        sentinel = object()
        try:
            while True:
                read_task = asyncio.create_task(asyncio.to_thread(next, iterator, sentinel))
                try:
                    batch = await asyncio.shield(read_task)
                except asyncio.CancelledError:
                    await read_task
                    raise
                if batch is sentinel:
                    return
                yield cast(list[ExcelPushRecord], batch)
        finally:
            close = getattr(iterator, "close", None)
            if close is not None:
                await asyncio.to_thread(close)

    def _peak_rss_mb(self) -> float:
        return self._process.memory_info().rss / (1024 * 1024)

    async def _insert_task(
        self, task_id: int, template_id: int, shop_number: int, file_name: str
    ) -> None:
        async with self._router.session(0) as session:
            await session.execute(
                text(
                    "INSERT INTO `t_coupon_task` "
                    "(`id`, `template_id`, `shop_number`, `file_name`, `status`) "
                    "VALUES (:id, :template_id, :shop_number, :file_name, 'PENDING')"
                ),
                {
                    "id": task_id,
                    "template_id": template_id,
                    "shop_number": shop_number,
                    "file_name": file_name,
                },
            )
            await session.commit()

    async def _update_task(
        self,
        task_id: int,
        *,
        status: str,
        total_rows: int,
        enqueued_rows: int,
        peak_rss_mb: float,
        error_message: str | None,
    ) -> None:
        async with self._router.session(0) as session:
            await session.execute(
                text(
                    "UPDATE `t_coupon_task` SET `total_rows` = :total_rows, "
                    "`enqueued_rows` = :enqueued_rows, `peak_rss_mb` = :peak_rss_mb, "
                    "`status` = CASE WHEN :status = 'QUEUED' AND :total_rows = 0 "
                    "THEN 'DONE' WHEN :status = 'QUEUED' AND :total_rows > 0 "
                    "AND `processed_rows` >= :total_rows THEN 'DONE' ELSE :status END, "
                    "`error_message` = :error_message WHERE `id` = :id"
                ),
                {
                    "id": task_id,
                    "status": status,
                    "total_rows": total_rows,
                    "enqueued_rows": enqueued_rows,
                    "peak_rss_mb": peak_rss_mb,
                    "error_message": error_message,
                },
            )
            await session.commit()
