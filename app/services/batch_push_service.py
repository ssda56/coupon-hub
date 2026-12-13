"""Million-row streaming Excel batch push service."""

from pathlib import Path

from app.core.logging import get_logger
from app.core.redis_client import RedisManager
from app.core.sharding import ShardingRouter
from app.core.snowflake import SnowflakeGenerator
from app.domain.excel_streamer import StreamingExcelReader
from app.domain.schemas import BatchPushTaskStatus

logger = get_logger(__name__)


class BatchPushService:
    """Streams uploaded Excel files into bounded ARQ jobs while tracking RSS memory."""

    def __init__(
        self,
        router: ShardingRouter,
        redis_manager: RedisManager,
        id_gen: SnowflakeGenerator,
        reader: StreamingExcelReader | None = None,
    ) -> None:
        self._router = router
        self._redis = redis_manager
        self._id_gen = id_gen
        self._reader = reader or StreamingExcelReader()

    async def submit_excel_push(self, template_id: int, file_path: Path) -> BatchPushTaskStatus:
        """Create `t_coupon_task` record and stream Excel batches into ARQ queue.

        TODO(phase-3): Persist task metadata, stream batches with `self._reader.iter_batches`,
            track peak RSS via `psutil`, and enqueue `persist_batch_push` ARQ jobs.
        """
        task_id = self._id_gen.next_id()
        logger.info(
            "batch_push_skeleton",
            task_id=task_id,
            template_id=template_id,
            file=str(file_path),
        )
        raise NotImplementedError(
            "BatchPushService.submit_excel_push() will be implemented in Phase 3"
        )
