"""Benchmark O(1)-memory streaming XLSX parsing (defaults to one million rows)."""

import argparse
import gc
import json
import math
import sys
import tempfile
import time
from pathlib import Path

import psutil
from openpyxl import Workbook

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.domain.excel_streamer import StreamingExcelReader


def _write_rows(file_path: Path, rows: int) -> None:
    workbook = Workbook(write_only=True)
    sheet = workbook.create_sheet("users")
    sheet.append(["user_id"])
    for user_id in range(1, rows + 1):
        sheet.append([user_id])
    workbook.save(file_path)
    workbook.close()


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--batch-size", type=int, default=1_000)
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args()
    if args.rows < 0:
        parser.error("--rows must be non-negative")
    if args.batch_size <= 0:
        parser.error("--batch-size must be positive")
    return args


def main() -> None:
    args = _parse_args()
    process = psutil.Process()
    with tempfile.TemporaryDirectory(prefix="coupon-hub-excel-") as temp_dir:
        file_path = Path(temp_dir) / "users.xlsx"
        _write_rows(file_path, args.rows)
        gc.collect()
        baseline_rss_mb = process.memory_info().rss / (1024 * 1024)
        peak_rss_mb = baseline_rss_mb
        parsed_rows = 0
        batch_count = 0
        max_batch_rows = 0
        started = time.perf_counter()
        for batch in StreamingExcelReader(args.batch_size).iter_batches(file_path):
            parsed_rows += len(batch)
            batch_count += 1
            max_batch_rows = max(max_batch_rows, len(batch))
            peak_rss_mb = max(peak_rss_mb, process.memory_info().rss / (1024 * 1024))
        elapsed = time.perf_counter() - started
        file_size_mb = file_path.stat().st_size / (1024 * 1024)

    if parsed_rows != args.rows:
        raise RuntimeError(f"parsed {parsed_rows} rows, expected {args.rows}")
    expected_batches = math.ceil(args.rows / args.batch_size) if args.rows else 0
    if batch_count != expected_batches:
        raise RuntimeError(f"received {batch_count} batches, expected {expected_batches}")
    result = {
        "rows": parsed_rows,
        "batch_size": args.batch_size,
        "batches": batch_count,
        "max_batch_rows": max_batch_rows,
        "elapsed_seconds": round(elapsed, 4),
        "rows_per_second": round(parsed_rows / elapsed, 2) if elapsed else 0,
        "baseline_rss_mb": round(baseline_rss_mb, 2),
        "peak_rss_mb": round(peak_rss_mb, 2),
        "rss_growth_mb": round(peak_rss_mb - baseline_rss_mb, 2),
        "file_size_mb": round(file_size_mb, 2),
    }
    payload = json.dumps(result, ensure_ascii=False, sort_keys=True)
    if args.output is not None:
        args.output.write_text(payload + "\n", encoding="utf-8")
    print(payload)


if __name__ == "__main__":
    main()
