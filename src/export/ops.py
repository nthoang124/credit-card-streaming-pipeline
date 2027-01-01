"""Tác vụ vận hành HDFS an toàn (Seminar 2 mở rộng):

1. Daily Compaction (Nguyên tắc 4B — Small File Problem):
   Gộp toàn bộ `part-*.csv` nhỏ trong từng phân vùng
   `/credit_card/processed/accepted/run_id=.../ingestion_date=.../`
   thành 1 tệp `part-00000-compacted.csv` duy nhất, có đối soát số dòng, tổng USD/VND và SHA-256
   trước & sau khi hoán đổi (tự động khôi phục từ `_pre_compact_backup` nếu xảy ra lỗi).

2. Atomic Snapshot Rollback:
   Khôi phục tức thì bản dự phòng `transactions.prev.csv` & `manifest.prev.json` lên bản công bố
   chính sau khi xác thực lại SHA-256, giữ lại bản cũ để có thể đảo ngược nếu cần, và ghi Audit Log.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import logging
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.parse import quote
from zoneinfo import ZoneInfo

from hdfs import InsecureClient

from common.alerts import notify_snapshot_rolled_back
from common.config import Settings, settings
from common.schemas import ACCEPTED_COLUMNS
from export.snapshot import (
    _amount_vnd,
    _csv_rows,
    _exists,
    _is_hidden,
    _list,
    _parse_timestamp,
    _partition_value,
    _read_bytes,
    _summarize,
)

logger = logging.getLogger("export.ops")


class CompactionError(RuntimeError):
    """Ném ra khi đối soát trước/sau compaction không khớp hoặc lỗi hoán đổi."""


class RollbackError(RuntimeError):
    """Ném ra khi không thể rollback an toàn (thiếu bản .prev hoặc sai SHA-256)."""


@dataclass(frozen=True)
class CompactionResult:
    run_id: str
    ingestion_date: str
    partition_dir: str
    status: str  # "COMPACTED" | "DRY_RUN" | "SKIPPED"
    source_file_count: int
    target_file_count: int
    file_reduction_pct: float
    source_total_bytes: int
    compacted_bytes: int
    raw_row_count: int
    unique_row_count: int
    duplicate_rows_removed: int
    total_amount_usd: str
    total_amount_vnd: str
    checksum_sha256: str | None
    output_file: str | None
    reason: str


def _hdfs_client(cfg: Settings = settings) -> InsecureClient:
    return InsecureClient(cfg.webhdfs_url, user=cfg.hdfs_user)


def _parse_usd(raw: str) -> Decimal:
    try:
        return Decimal(raw.strip())
    except (InvalidOperation, ValueError) as exc:
        raise CompactionError(f"Giá trị amount_usd không hợp lệ: {raw!r}") from exc


def _collect_partition_sources(
    client: Any, part_dir: str
) -> tuple[list[str], list[str], int]:
    """Liệt kê (danh sách file part-*.csv, danh sách tên mục gốc để backup, tổng byte)."""
    csv_files: list[str] = []
    top_entries: list[str] = []
    total_bytes = 0

    for name, meta in sorted(client.list(part_dir, status=True), key=lambda pair: pair[0]):
        if _is_hidden(name):
            continue
        full = f"{part_dir}/{name}"
        if meta.get("type") == "FILE" and name.startswith("part-") and name.endswith(".csv"):
            csv_files.append(full)
            top_entries.append(name)
            total_bytes += int(meta.get("length", 0))
        elif meta.get("type") == "DIRECTORY":
            batch_id = _partition_value(name, "batch_id")
            if batch_id is None or not batch_id.isdecimal():
                continue
            sub_files = []
            for sub_name, sub_meta in sorted(
                client.list(full, status=True), key=lambda pair: pair[0]
            ):
                if (
                    sub_meta.get("type") == "FILE"
                    and not _is_hidden(sub_name)
                    and sub_name.startswith("part-")
                    and sub_name.endswith(".csv")
                ):
                    sub_files.append(f"{full}/{sub_name}")
                    total_bytes += int(sub_meta.get("length", 0))
            if sub_files:
                csv_files.extend(sub_files)
                top_entries.append(name)

    return sorted(csv_files), top_entries, total_bytes


def _summarize_accepted_bytes(content: bytes, path: str) -> tuple[int, Decimal, int, str]:
    """Đọc lại file accepted đã gộp và trả về (row_count, sum_usd, sum_vnd, sha256)."""
    seen: set[str] = set()
    sum_usd = Decimal("0")
    sum_vnd = 0
    for row in _csv_rows(content, ACCEPTED_COLUMNS, path):
        ev_id = row["event_id"]
        if not ev_id or ev_id in seen:
            raise CompactionError(f"{path}: thiếu hoặc trùng event_id={ev_id!r}")
        seen.add(ev_id)
        sum_usd += _parse_usd(row["amount_usd"])
        sum_vnd += _amount_vnd(row["amount_vnd"])
    return len(seen), sum_usd, sum_vnd, hashlib.sha256(content).hexdigest()


def _compact_one_partition(
    client: Any,
    *,
    run_id: str,
    ingestion_date: str,
    part_dir: str,
    dry_run: bool,
    cfg: Settings,
    now_fn: Callable[[ZoneInfo], datetime],
) -> CompactionResult:
    source_files, top_entries, source_bytes = _collect_partition_sources(client, part_dir)
    src_count = len(source_files)
    if src_count <= 1:
        return CompactionResult(
            run_id=run_id,
            ingestion_date=ingestion_date,
            partition_dir=part_dir,
            status="SKIPPED",
            source_file_count=src_count,
            target_file_count=src_count,
            file_reduction_pct=0.0,
            source_total_bytes=source_bytes,
            compacted_bytes=source_bytes,
            raw_row_count=0,
            unique_row_count=0,
            duplicate_rows_removed=0,
            total_amount_usd="0",
            total_amount_vnd="0",
            checksum_sha256=None,
            output_file=source_files[0] if source_files else None,
            reason=f"Phân vùng chỉ có {src_count} tệp part-*.csv, không cần gộp.",
        )

    # Đọc toàn bộ file nguồn, loại trùng event_id (giữ processed_at sớm nhất)
    kept: dict[str, tuple[datetime, dict[str, str]]] = {}
    raw_rows = 0
    for path in source_files:
        for row in _csv_rows(_read_bytes(client, path), ACCEPTED_COLUMNS, path):
            raw_rows += 1
            ev_id = row["event_id"]
            if not ev_id:
                raise CompactionError(f"{path}: phát hiện dòng thiếu event_id")
            if row["run_id"] != run_id:
                raise CompactionError(
                    f"{path}: event_id={ev_id} thuộc run_id={row['run_id']!r}, "
                    f"không phải {run_id!r}"
                )
            proc_at = _parse_timestamp(row["processed_at"], "processed_at")
            if ev_id not in kept or proc_at < kept[ev_id][0]:
                kept[ev_id] = (proc_at, row)

    sorted_rows = sorted(
        (r for _, r in kept.values()),
        key=lambda r: (r["source_file_id"], int(r["source_row_number"])),
    )
    if not sorted_rows:
        raise CompactionError(f"{part_dir}: các tệp part-*.csv không chứa dòng dữ liệu nào.")

    buf = io.StringIO(newline="")
    writer = csv.DictWriter(buf, ACCEPTED_COLUMNS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(sorted_rows)
    compacted_bytes = buf.getvalue().encode("utf-8")

    exp_rows, exp_usd, exp_vnd, exp_sha = _summarize_accepted_bytes(
        compacted_bytes, f"{part_dir}/part-00000-compacted.csv"
    )
    reduction_pct = round((src_count - 1) / src_count * 100.0, 2)
    dup_removed = raw_rows - exp_rows
    target_file = f"{part_dir}/part-00000-compacted.csv"

    if dry_run:
        return CompactionResult(
            run_id=run_id,
            ingestion_date=ingestion_date,
            partition_dir=part_dir,
            status="DRY_RUN",
            source_file_count=src_count,
            target_file_count=1,
            file_reduction_pct=reduction_pct,
            source_total_bytes=source_bytes,
            compacted_bytes=len(compacted_bytes),
            raw_row_count=raw_rows,
            unique_row_count=exp_rows,
            duplicate_rows_removed=dup_removed,
            total_amount_usd=format(exp_usd, "f"),
            total_amount_vnd=str(exp_vnd),
            checksum_sha256=exp_sha,
            output_file=target_file,
            reason=(
                f"DRY-RUN: Sẽ gộp {src_count} tệp nhỏ → 1 tệp duy nhất "
                f"(giảm {reduction_pct}% metadata NameNode)."
            ),
        )

    # Bước 1: Ghi tệp gộp vào thư mục ẩn tạm thời & đối soát ngược
    tmp_dir = f"{part_dir}/_compacting_tmp"
    backup_dir = f"{part_dir}/_pre_compact_backup"
    tmp_file = f"{tmp_dir}/part-00000-compacted.csv"
    client.delete(tmp_dir, recursive=True)
    client.delete(backup_dir, recursive=True)
    client.write(tmp_file, data=compacted_bytes, overwrite=True)

    got_rows, got_usd, got_vnd, got_sha = _summarize_accepted_bytes(
        _read_bytes(client, tmp_file), tmp_file
    )
    if (got_rows, got_usd, got_vnd, got_sha) != (exp_rows, exp_usd, exp_vnd, exp_sha):
        client.delete(tmp_dir, recursive=True)
        raise CompactionError(
            f"Đối soát trước khi hoán đổi thất bại tại {tmp_file}: "
            f"cần ({exp_rows}, {exp_usd}, {exp_vnd}), đọc được ({got_rows}, {got_usd}, {got_vnd})"
        )

    # Bước 2: Di chuyển tệp cũ vào _pre_compact_backup rồi đổi tên tệp gộp ra chính thức
    moved_entries: list[str] = []
    swapped_target = False
    try:
        client.makedirs(backup_dir)
        for entry in top_entries:
            client.rename(f"{part_dir}/{entry}", f"{backup_dir}/{entry}")
            moved_entries.append(entry)
        client.rename(tmp_file, target_file)
        swapped_target = True

        # Bước 3: Đối soát hậu kiểm trên tệp đích
        post_rows, post_usd, post_vnd, post_sha = _summarize_accepted_bytes(
            _read_bytes(client, target_file), target_file
        )
        if (post_rows, post_usd, post_vnd, post_sha) != (exp_rows, exp_usd, exp_vnd, exp_sha):
            raise CompactionError(
                f"Đối soát hậu kiểm thất bại tại {target_file}: checksum/số liệu không khớp!"
            )
    except Exception:
        # Khôi phục nguyên trạng từ _pre_compact_backup nếu có lỗi giữa chừng
        if swapped_target and _exists(client, target_file):
            client.delete(target_file)
        for entry in reversed(moved_entries):
            src_bak = f"{backup_dir}/{entry}"
            dst_orig = f"{part_dir}/{entry}"
            if _exists(client, src_bak) and not _exists(client, dst_orig):
                client.rename(src_bak, dst_orig)
        client.delete(tmp_dir, recursive=True)
        client.delete(backup_dir, recursive=True)
        raise

    # Bước 4: Dọn backup tạm và ghi Audit Log compaction
    client.delete(backup_dir, recursive=True)
    client.delete(tmp_dir, recursive=True)

    result = CompactionResult(
        run_id=run_id,
        ingestion_date=ingestion_date,
        partition_dir=part_dir,
        status="COMPACTED",
        source_file_count=src_count,
        target_file_count=1,
        file_reduction_pct=reduction_pct,
        source_total_bytes=source_bytes,
        compacted_bytes=len(compacted_bytes),
        raw_row_count=raw_rows,
        unique_row_count=exp_rows,
        duplicate_rows_removed=dup_removed,
        total_amount_usd=format(exp_usd, "f"),
        total_amount_vnd=str(exp_vnd),
        checksum_sha256=exp_sha,
        output_file=target_file,
        reason=(
            f"Đã gộp an toàn {src_count} tệp nhỏ → 1 tệp duy nhất "
            f"(giảm {reduction_pct}% file, đối soát 100% khớp)."
        ),
    )

    ts = now_fn(ZoneInfo(cfg.timezone)).isoformat(timespec="seconds")
    audit_payload = {"compacted_at": ts, **asdict(result)}
    audit_path = cfg.hdfs_path(
        "audit", "reconciliation", f"compaction_{quote(run_id, safe='')}_{ingestion_date}.json"
    )
    client.write(
        audit_path,
        data=json.dumps(audit_payload, ensure_ascii=False, indent=2).encode("utf-8"),
        overwrite=True,
    )
    logger.info("[Compaction] %s (%s): %s", run_id, ingestion_date, result.reason)
    return result


def compact_accepted_partition(
    run_id: str,
    ingestion_date: str | None = None,
    *,
    dry_run: bool = False,
    hdfs_client: Any | None = None,
    cfg: Settings = settings,
    now_fn: Callable[[ZoneInfo], datetime] = datetime.now,
) -> list[CompactionResult]:
    """Gộp các tệp nhỏ `part-*.csv` của một `run_id` (tất cả ngày hoặc 1 ngày cụ thể)."""
    client = hdfs_client or _hdfs_client(cfg)
    run_dir = cfg.hdfs_path("processed", "accepted", f"run_id={quote(run_id, safe='')}")
    if not _exists(client, run_dir):
        raise FileNotFoundError(f"Không tìm thấy thư mục accepted cho run_id={run_id}: {run_dir}")

    if ingestion_date is not None:
        part_dir = f"{run_dir}/ingestion_date={ingestion_date}"
        if not _exists(client, part_dir):
            raise FileNotFoundError(f"Không tìm thấy phân vùng {part_dir}")
        dates = [(ingestion_date, part_dir)]
    else:
        dates = [
            (val, f"{run_dir}/{name}")
            for name in _list(client, run_dir, "DIRECTORY")
            if (val := _partition_value(name, "ingestion_date")) is not None
        ]
        if not dates:
            raise FileNotFoundError(f"Không có phân vùng ingestion_date=* trong {run_dir}")

    return [
        _compact_one_partition(
            client,
            run_id=run_id,
            ingestion_date=ing_date,
            part_dir=part_dir,
            dry_run=dry_run,
            cfg=cfg,
            now_fn=now_fn,
        )
        for ing_date, part_dir in dates
    ]


def rollback_published_snapshot(
    *,
    reason: str = "Khôi phục thủ công về bản dự phòng .prev",
    dry_run: bool = False,
    hdfs_client: Any | None = None,
    cfg: Settings = settings,
    now_fn: Callable[[ZoneInfo], datetime] = datetime.now,
) -> dict[str, Any]:
    """Khôi phục nguyên tử `published/transactions.prev.csv` & `manifest.prev.json` thành bản chính.

    - Kiểm tra lại SHA-256, số dòng và tổng VND của bản `.prev` trước khi hoán đổi.
    - Đổi chỗ hai bản (bản bị rollback được lưu lại sang `*.prev.*` để có thể đảo ngược nếu nhầm).
    - Ghi nhật ký kiểm toán vào `/credit_card/audit/reconciliation/rollback_<timestamp>.json`.
    """
    client = hdfs_client or _hdfs_client(cfg)
    pub_dir = cfg.hdfs_path("reports", "published")

    cur_csv = f"{pub_dir}/transactions.csv"
    cur_manifest = f"{pub_dir}/manifest.json"
    prev_csv = f"{pub_dir}/transactions.prev.csv"
    prev_manifest = f"{pub_dir}/manifest.prev.json"

    if not _exists(client, prev_csv) or not _exists(client, prev_manifest):
        raise RollbackError(
            "Không thể rollback: thiếu transactions.prev.csv hoặc manifest.prev.json "
            f"trong {pub_dir}."
        )

    try:
        target_manifest = json.loads(_read_bytes(client, prev_manifest))
    except ValueError as exc:
        raise RollbackError(f"manifest.prev.json không phải JSON hợp lệ: {exc}") from exc

    required_keys = ("snapshot_id", "row_count", "total_amount_vnd", "checksum_sha256")
    for key in required_keys:
        if key not in target_manifest:
            raise RollbackError(f"manifest.prev.json thiếu trường bắt buộc {key!r}")

    prev_bytes = _read_bytes(client, prev_csv)
    expected_summary = {
        "row_count": target_manifest["row_count"],
        "total_amount_vnd": target_manifest["total_amount_vnd"],
        "checksum_sha256": target_manifest["checksum_sha256"],
    }
    actual_summary = _summarize(prev_bytes, prev_csv)
    if actual_summary != expected_summary:
        raise RollbackError(
            "Bản dự phòng transactions.prev.csv không khớp checksum/số liệu "
            "với manifest.prev.json! "
            f"Cần {expected_summary}, thực tế {actual_summary}"
        )

    from_snapshot_id = None
    if _exists(client, cur_manifest):
        try:
            from_snapshot_id = json.loads(_read_bytes(client, cur_manifest)).get("snapshot_id")
        except ValueError:
            from_snapshot_id = "CORRUPTED"

    now = now_fn(ZoneInfo(cfg.timezone))
    ts_iso = now.isoformat(timespec="seconds")
    ts_tag = now.strftime("%Y%m%d_%H%M%S")

    record: dict[str, Any] = {
        "status": "DRY_RUN" if dry_run else "ROLLED_BACK",
        "rolled_back_at": ts_iso,
        "from_snapshot_id": from_snapshot_id,
        "to_snapshot_id": target_manifest["snapshot_id"],
        "run_id": target_manifest.get("run_id"),
        "row_count": target_manifest["row_count"],
        "total_amount_vnd": target_manifest["total_amount_vnd"],
        "verified_checksum_sha256": target_manifest["checksum_sha256"],
        "reason": reason,
    }
    if dry_run:
        return record

    # Hoán đổi an toàn qua file ẩn `_rollback_old_*`
    tmp_csv = f"{pub_dir}/_rollback_old_transactions.csv"
    tmp_manifest = f"{pub_dir}/_rollback_old_manifest.json"
    client.delete(tmp_csv)
    client.delete(tmp_manifest)

    had_cur_csv = _exists(client, cur_csv)
    had_cur_manifest = _exists(client, cur_manifest)
    moved_cur_csv = False
    moved_cur_manifest = False
    promoted_csv = False
    promoted_manifest = False

    try:
        if had_cur_csv:
            client.rename(cur_csv, tmp_csv)
            moved_cur_csv = True
        if had_cur_manifest:
            client.rename(cur_manifest, tmp_manifest)
            moved_cur_manifest = True

        client.rename(prev_csv, cur_csv)
        promoted_csv = True
        client.rename(prev_manifest, cur_manifest)
        promoted_manifest = True

        # Xác thực hậu kiểm trên bản vừa khôi phục
        post_summary = _summarize(_read_bytes(client, cur_csv), cur_csv)
        post_manifest = json.loads(_read_bytes(client, cur_manifest))
        if post_summary != expected_summary or post_manifest != target_manifest:
            raise RollbackError("Xác thực hậu kiểm sau rollback thất bại!")

        # Giữ lại bản vừa bị thay thế sang *.prev.* để cho phép đảo ngược lại nếu cần
        if moved_cur_csv:
            client.rename(tmp_csv, prev_csv)
        if moved_cur_manifest:
            client.rename(tmp_manifest, prev_manifest)
    except Exception:
        # Khôi phục trạng thái ban đầu nếu bất kỳ bước đổi tên nào lỗi
        if promoted_manifest and _exists(client, cur_manifest):
            client.rename(cur_manifest, prev_manifest)
        if promoted_csv and _exists(client, cur_csv):
            client.rename(cur_csv, prev_csv)
        if (
            moved_cur_manifest
            and _exists(client, tmp_manifest)
            and not _exists(client, cur_manifest)
        ):
            client.rename(tmp_manifest, cur_manifest)
        if moved_cur_csv and _exists(client, tmp_csv) and not _exists(client, cur_csv):
            client.rename(tmp_csv, cur_csv)
        raise

    audit_path = cfg.hdfs_path("audit", "reconciliation", f"rollback_{ts_tag}.json")
    client.write(
        audit_path,
        data=json.dumps(record, ensure_ascii=False, indent=2).encode("utf-8"),
        overwrite=True,
    )
    record["audit_path"] = audit_path
    notify_snapshot_rolled_back(record, cfg=cfg)
    logger.info(
        "[Rollback] Đã khôi phục thành công %s → %s (SHA-256 hợp lệ, audit=%s)",
        from_snapshot_id,
        target_manifest["snapshot_id"],
        audit_path,
    )
    return record
