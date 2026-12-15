"""Offline tests proving the Excel reader yields bounded batches."""

from pathlib import Path

from openpyxl import Workbook

from app.domain.excel_streamer import StreamingExcelReader


def test_reader_yields_bounded_batches_and_skips_blank_rows(tmp_path: Path) -> None:
    file_path = tmp_path / "users.xlsx"
    workbook = Workbook()
    sheet = workbook.active
    assert sheet is not None
    sheet.append(["user_id", "phone"])
    for user_id in range(5):
        sheet.append([user_id + 1, f"1380000000{user_id}"])
    sheet.append([None, None])
    sheet.append([6, "13800000005"])
    workbook.save(file_path)
    workbook.close()

    batches = list(StreamingExcelReader(batch_size=2).iter_batches(file_path))

    assert [len(batch) for batch in batches] == [2, 2, 2]
    assert [record.user_id for batch in batches for record in batch] == [1, 2, 3, 4, 5, 6]
    assert batches[0][0].row_number == 2
