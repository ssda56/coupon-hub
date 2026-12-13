"""O(1)-memory streaming XLSX reader for million-row coupon batch pushes.

Avoids OOM from full-DOM loaders (`pandas.read_excel` / default `openpyxl`) by
yielding bounded batches of user IDs via streaming XML / read-only iteration.
"""

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import openpyxl


@dataclass(frozen=True, slots=True)
class ExcelPushRecord:
    """Normalized row yielded by the streaming Excel reader."""

    row_number: int
    user_id: int
    phone: str = ""


class StreamingExcelReader:
    """Streams `.xlsx` rows in bounded batches with constant memory footprint."""

    def __init__(self, batch_size: int = 1000) -> None:
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        self._batch_size = batch_size

    def iter_batches(self, file_path: Path) -> Iterator[list[ExcelPushRecord]]:
        """Yield batches of `ExcelPushRecord` using openpyxl read-only streaming mode.

        TODO(phase-3): Add optional fast-path XML `iterparse` engine for 1M-row benchmarks.
        """
        wb = openpyxl.load_workbook(filename=file_path, read_only=True, data_only=True)
        try:
            ws = wb.active
            if ws is None:
                return
            batch: list[ExcelPushRecord] = []
            for idx, row in enumerate(ws.iter_rows(min_row=2, values_only=True), start=2):
                if not row or row[0] is None:
                    continue
                user_id = int(str(row[0]).strip())
                phone = str(row[1]).strip() if len(row) > 1 and row[1] is not None else ""
                batch.append(ExcelPushRecord(row_number=idx, user_id=user_id, phone=phone))
                if len(batch) >= self._batch_size:
                    yield batch
                    batch = []
            if batch:
                yield batch
        finally:
            wb.close()
