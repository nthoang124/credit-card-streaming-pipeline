"""Khôi phục tức thì snapshot đã công bố về bản dự phòng *.prev.* (có xác thực SHA-256).

Ví dụ:
    python scripts/rollback_snapshot.py --dry-run
    python scripts/rollback_snapshot.py --reason "Kiểm thử khôi phục bản trước khi vấn đáp"
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from export.ops import RollbackError, rollback_published_snapshot  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Khôi phục nguyên tử published/transactions.prev.csv về bản công bố chính."
    )
    parser.add_argument(
        "--reason",
        default="Khôi phục thủ công về bản dự phòng .prev",
        help="Lý do rollback để lưu vào nhật ký kiểm toán HDFS.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Chỉ xác thực SHA-256 và xem trước bản chụp đích, không đổi tệp trên HDFS.",
    )
    parser.add_argument("--json", action="store_true", help="In kết quả dạng JSON.")
    args = parser.parse_args(argv)

    try:
        result = rollback_published_snapshot(reason=args.reason, dry_run=args.dry_run)
    except RollbackError as exc:
        print(f"[LỖI ROLLBACK] {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

    print("=== SNAPSHOT ROLLBACK (published/ ← *.prev.*) ===")
    print(f"Trạng thái      : {result['status']}")
    print(f"Bản chụp cũ     : {result['from_snapshot_id']}")
    print(f"Khôi phục sang  : {result['to_snapshot_id']} (run_id={result['run_id']})")
    print(f"Số dòng / VND   : {result['row_count']} dòng | {result['total_amount_vnd']} VND")
    print(f"SHA-256 hợp lệ  : {result['verified_checksum_sha256']}")
    print(f"Lý do           : {result['reason']}")
    if result.get("audit_path"):
        print(f"Audit Log HDFS  : {result['audit_path']}")
        print("-> Bấm 'Làm mới' trên Power BI Desktop để thấy báo cáo quay về bản chụp trước.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
