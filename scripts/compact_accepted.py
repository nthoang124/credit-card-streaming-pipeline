"""Gộp các tệp nhỏ part-*.csv trên HDFS thành 1 tệp duy nhất (Daily Compaction — Seminar 2 4B).

Ví dụ:
    python scripts/compact_accepted.py run_20261229_144034_full --dry-run
    python scripts/compact_accepted.py run_20261229_144034_full --ingestion-date 2026-12-29
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from export.ops import CompactionError, compact_accepted_partition  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Gộp tệp nhỏ part-*.csv trong processed/accepted trên HDFS có đối soát tự động."
    )
    parser.add_argument(
        "run_id",
        help="Mã phiên run_id cần gộp tệp (VD: run_20261229_144034_full).",
    )
    parser.add_argument(
        "--ingestion-date",
        default=None,
        help="Chỉ gộp 1 ngày cụ thể YYYY-MM-DD (mặc định gộp mọi ngày của run_id).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Chỉ thống kê số tệp và đối soát thử, không ghi đè dữ liệu trên HDFS.",
    )
    parser.add_argument("--json", action="store_true", help="In kết quả dạng JSON.")
    args = parser.parse_args(argv)

    try:
        results = compact_accepted_partition(
            args.run_id,
            ingestion_date=args.ingestion_date,
            dry_run=args.dry_run,
        )
    except (FileNotFoundError, CompactionError) as exc:
        print(f"[LỖI COMPACTION] {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps([asdict(r) for r in results], ensure_ascii=False, indent=2))
        return 0

    print("=== DAILY COMPACTION (HDFS processed/accepted) ===")
    for r in results:
        print(
            f"- run_id={r.run_id} | ingestion_date={r.ingestion_date} | trạng thái: {r.status}"
        )
        print(
            f"  Số tệp: {r.source_file_count} → {r.target_file_count} "
            f"(giảm {r.file_reduction_pct:.2f}% metadata)"
        )
        if r.unique_row_count > 0:
            print(
                f"  Số dòng: {r.unique_row_count} (đã loại trùng: {r.duplicate_rows_removed}) | "
                f"USD={r.total_amount_usd} | VND={r.total_amount_vnd}"
            )
            print(f"  SHA-256: {r.checksum_sha256}")
        print(f"  Chi tiết: {r.reason}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
