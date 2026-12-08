"""Chép fixture A0 lên HDFS thành part-file accepted giống Spark ghi (task D2).

Mỗi run_id thành 1 partition run_id=<id>/ingestion_date=<ngày>/ gồm 2 part-file, header
ACCEPTED_COLUMNS. Hai bản sao của cùng event_id nằm ở 2 part-file khác nhau để D3 thử loại trùng.
Kèm các file rác Spark hay để lại (_SUCCESS, .crc, _temporary) để kiểm tra
resolve_inputs bỏ qua đúng.

Chạy: docker compose run --rm tools python scripts/upload_accepted_fixture.py
"""

from __future__ import annotations

import argparse
import csv
import io
from collections import defaultdict
from pathlib import Path

from common.schemas import ACCEPTED_COLUMNS
from export.snapshot import ACCEPTED_DIR, client

FIXTURE = Path(__file__).resolve().parents[1] / "data" / "fixtures" / "accepted_sample.csv"


def split_parts(rows: list[dict]) -> list[list[dict]]:
    """Chia đôi theo thứ tự; bản sao event_id rơi vào part-file khác với bản đầu."""
    half = (len(rows) + 1) // 2
    parts: list[list[dict]] = [[], []]
    where: dict[str, int] = {}
    for i, row in enumerate(rows):
        idx = 0 if i < half else 1
        first = where.get(row["event_id"])
        if first is not None:
            idx = 1 - first
        where.setdefault(row["event_id"], idx)
        parts[idx].append(row)
    return parts


def to_csv(rows: list[dict]) -> str:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, ACCEPTED_COLUMNS, extrasaction="ignore", lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--fixture", type=Path, default=FIXTURE)
    parser.add_argument(
        "--no-junk", action="store_true", help="không tạo file rác _SUCCESS/_temporary/..."
    )
    args = parser.parse_args()

    with args.fixture.open(encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))

    groups: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for row in rows:
        groups[(row["run_id"], row["ingestion_date"])].append(row)

    hdfs = client()
    for run_id in sorted({run_id for run_id, _ in groups}):
        # Xóa cả run để chạy lại script không để sót file cũ
        hdfs.delete(f"{ACCEPTED_DIR}/run_id={run_id}", recursive=True)

    for (run_id, ingestion_date), group in sorted(groups.items()):
        part_dir = f"{ACCEPTED_DIR}/run_id={run_id}/ingestion_date={ingestion_date}"
        for i, part in enumerate(split_parts(group)):
            path = f"{part_dir}/part-{i:05d}-fixture.c000.csv"
            hdfs.write(path, data=to_csv(part), encoding="utf-8", overwrite=True)
            print(f"{path}  ({len(part)} dòng)")
        if not args.no_junk:
            hdfs.write(f"{part_dir}/.part-00000-fixture.c000.csv.crc", data=b"", overwrite=True)
            hdfs.write(
                f"{part_dir}/_temporary/0/part-00002-chua-commit.csv",
                data=to_csv(group[:1]), encoding="utf-8", overwrite=True,
            )

    if not args.no_junk:
        # Không tạo _spark_metadata ở đây: Spark đọc accepted/ thấy thư mục đó sẽ chỉ tin
        # metadata log (đang rỗng) và ra 0 file. Trường hợp này đã có trong unit test.
        hdfs.write(f"{ACCEPTED_DIR}/_SUCCESS", data=b"", overwrite=True)
        print("Đã thêm file rác: _SUCCESS, .crc, _temporary/")


if __name__ == "__main__":
    main()
