"""Offline tests for background Excel streaming, progress metadata, and cleanup."""

from __future__ import annotations

import asyncio
import threading
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import fakeredis.aioredis
import pytest
from openpyxl import Workbook

from app.core.config import Settings
from app.core.snowflake import SnowflakeGenerator
from app.domain.excel_streamer import ExcelPushRecord, StreamingExcelReader
from app.services.batch_push_service import BatchPushError, BatchPushService


class FakeSession:
    def __init__(self) -> None:
        self.statements: list[tuple[str, dict[str, Any]]] = []
        self.commits = 0

    async def execute(self, statement: Any, params: dict[str, Any]) -> None:
        self.statements.append((str(statement), params))

    async def commit(self) -> None:
        self.commits += 1


class FakeRouter:
    def __init__(self) -> None:
        self.sessions: list[FakeSession] = []

    @asynccontextmanager
    async def session(self, db_idx: int) -> Any:
        assert db_idx == 0
        session = FakeSession()
        self.sessions.append(session)
        yield session


class FakeRedisManager:
    def __init__(self, client: fakeredis.aioredis.FakeRedis) -> None:
        self.client = client
        self.jobs: list[tuple[str, dict[str, Any]]] = []

    async def enqueue_job(self, function: str, *, job_id: str, **kwargs: Any) -> None:
        self.jobs.append((function, {"job_id": job_id, **kwargs}))


class ThreadRecordingReader:
    def __init__(self) -> None:
        self.thread_id: int | None = None

    def iter_batches(self, _file_path: Path) -> Any:
        self.thread_id = threading.get_ident()
        yield [ExcelPushRecord(row_number=2, user_id=1)]


class FailingReader:
    def iter_batches(self, _file_path: Path) -> Any:
        raise RuntimeError("simulated xlsx parse failure")
        yield []  # pragma: no cover


class BlockingReader:
    def __init__(self) -> None:
        self.started = threading.Event()
        self.release = threading.Event()

    def iter_batches(self, _file_path: Path) -> Any:
        self.started.set()
        self.release.wait(timeout=5)
        yield [ExcelPushRecord(row_number=2, user_id=1)]


class StatusResult:
    def mappings(self) -> StatusResult:
        return self

    def one_or_none(self) -> dict[str, Any]:
        return {
            "id": 9007199254740995,
            "template_id": 9007199254740993,
            "status": "DONE",
            "total_rows": 5,
            "enqueued_rows": 5,
            "processed_rows": 5,
            "persisted_rows": 4,
            "peak_rss_mb": 42.5,
        }


class StatusSession:
    async def execute(self, _statement: Any, _params: dict[str, Any]) -> StatusResult:
        return StatusResult()


class StatusRouter:
    @asynccontextmanager
    async def session(self, db_idx: int) -> Any:
        assert db_idx == 0
        yield StatusSession()


def _write_excel(path: Path, rows: int) -> None:
    workbook = Workbook()
    sheet = workbook.active
    assert sheet is not None
    sheet.append(["user_id", "phone"])
    for user_id in range(1, rows + 1):
        sheet.append([user_id, f"1380000000{user_id}"])
    workbook.save(path)
    workbook.close()


async def test_submit_streams_in_background_thread_and_cleans_file(tmp_path: Path) -> None:
    file_path = tmp_path / "users.xlsx"
    _write_excel(file_path, rows=5)
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    await redis.hset("coupon:tpl:meta:9007199254740993", mapping={"shop_number": "10001"})
    queue = FakeRedisManager(redis)
    router = FakeRouter()
    reader = ThreadRecordingReader()
    service = BatchPushService(
        router,  # type: ignore[arg-type]
        queue,  # type: ignore[arg-type]
        SnowflakeGenerator(),
        reader=reader,  # type: ignore[arg-type]
        settings=Settings(excel_batch_size=2, excel_max_file_size_mb=1),
    )

    result = await service.submit_excel_push("9007199254740993", file_path)
    await service.wait_for_tasks()

    assert result.status == "PENDING"
    assert result.template_id == "9007199254740993"
    assert result.task_id.isdigit()
    assert reader.thread_id is not None and reader.thread_id != threading.get_ident()
    assert len(queue.jobs) == 1
    assert queue.jobs[0][1]["template_id"] == 9007199254740993
    assert not file_path.exists()
    assert "INSERT INTO `t_coupon_task`" in router.sessions[0].statements[0][0]
    update_sql, update_params = router.sessions[1].statements[0]
    assert "UPDATE `t_coupon_task`" in update_sql
    assert update_params["status"] == "QUEUED"
    assert update_params["total_rows"] == 1
    await redis.aclose()


async def test_empty_excel_marks_task_done_without_jobs(tmp_path: Path) -> None:
    file_path = tmp_path / "empty.xlsx"
    _write_excel(file_path, rows=0)
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    await redis.hset("coupon:tpl:meta:9001", mapping={"shop_number": "10001"})
    queue = FakeRedisManager(redis)
    router = FakeRouter()
    service = BatchPushService(
        router,  # type: ignore[arg-type]
        queue,  # type: ignore[arg-type]
        SnowflakeGenerator(),
        reader=StreamingExcelReader(batch_size=2),
        settings=Settings(excel_batch_size=2),
    )

    await service.submit_excel_push(9001, file_path)
    await service.wait_for_tasks()

    assert queue.jobs == []
    update_sql, update_params = router.sessions[1].statements[0]
    assert ":total_rows = 0" in update_sql and "THEN 'DONE'" in update_sql
    assert update_params["total_rows"] == 0
    assert not file_path.exists()
    await redis.aclose()


async def test_parse_failure_marks_failed_and_cleans_file(tmp_path: Path) -> None:
    file_path = tmp_path / "broken.xlsx"
    _write_excel(file_path, rows=1)
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    await redis.hset("coupon:tpl:meta:9001", mapping={"shop_number": "10001"})
    router = FakeRouter()
    service = BatchPushService(
        router,  # type: ignore[arg-type]
        FakeRedisManager(redis),  # type: ignore[arg-type]
        SnowflakeGenerator(),
        reader=FailingReader(),  # type: ignore[arg-type]
    )

    await service.submit_excel_push(9001, file_path)
    await service.wait_for_tasks()

    _update_sql, update_params = router.sessions[1].statements[0]
    assert update_params["status"] == "FAILED"
    assert "simulated xlsx parse failure" in update_params["error_message"]
    assert not file_path.exists()
    await redis.aclose()


async def test_cancellation_waits_for_reader_then_cleans_file(tmp_path: Path) -> None:
    file_path = tmp_path / "blocked.xlsx"
    _write_excel(file_path, rows=1)
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    await redis.hset("coupon:tpl:meta:9001", mapping={"shop_number": "10001"})
    router = FakeRouter()
    reader = BlockingReader()
    service = BatchPushService(
        router,  # type: ignore[arg-type]
        FakeRedisManager(redis),  # type: ignore[arg-type]
        SnowflakeGenerator(),
        reader=reader,  # type: ignore[arg-type]
    )

    await service.submit_excel_push(9001, file_path)
    task = next(iter(service._background_tasks))
    assert await asyncio.to_thread(reader.started.wait, 1)
    task.cancel()
    reader.release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert not file_path.exists()
    _update_sql, update_params = router.sessions[1].statements[0]
    assert update_params["status"] == "FAILED"
    assert update_params["error_message"] == "task cancelled"
    await redis.aclose()


async def test_submit_rejects_missing_template_and_cleans_file(tmp_path: Path) -> None:
    file_path = tmp_path / "users.xlsx"
    _write_excel(file_path, rows=1)
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    router = FakeRouter()
    service = BatchPushService(
        router,  # type: ignore[arg-type]
        FakeRedisManager(redis),  # type: ignore[arg-type]
        SnowflakeGenerator(),
        settings=Settings(excel_batch_size=2),
    )

    with pytest.raises(BatchPushError, match="metadata is missing"):
        await service.submit_excel_push(9999, file_path)

    assert router.sessions == []
    assert not file_path.exists()
    await redis.aclose()


async def test_get_task_status_maps_large_ids_and_processed_rows() -> None:
    redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    service = BatchPushService(
        StatusRouter(),  # type: ignore[arg-type]
        FakeRedisManager(redis),  # type: ignore[arg-type]
        SnowflakeGenerator(),
    )

    status = await service.get_task_status("9007199254740995")

    assert status is not None
    assert status.task_id == "9007199254740995"
    assert status.template_id == "9007199254740993"
    assert status.status == "DONE"
    assert status.processed_rows == 5
    assert status.persisted_rows == 4
    assert status.peak_rss_mb == 42.5
    await redis.aclose()
