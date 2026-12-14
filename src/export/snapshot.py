"""Tạo snapshot CSV công bố cho Power BI (mục 10). (Chủ trì: D)

Mỗi hàm tương ứng 1 task trong DAG report_snapshot_daily. TODO cho D: cài đặt từng bước.
Đọc/ghi HDFS qua WebHDFS (thư viện `hdfs`), không cần Hadoop client trong Airflow.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
from collections.abc import Iterator
from datetime import datetime
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

from hdfs import InsecureClient

from common.config import settings
from common.schemas import ACCEPTED_COLUMNS, PUBLISHED_COLUMNS, SCHEMA_VERSION

ACCEPTED_DIR = settings.hdfs_path("processed", "accepted")
STAGING_DIR = settings.hdfs_path("reports", "staging")
SNAPSHOTS_DIR = settings.hdfs_path("reports", "snapshots")
PUBLISHED_DIR = settings.hdfs_path("reports", "published")


def client() -> InsecureClient:
    return InsecureClient(settings.webhdfs_url, user=settings.hdfs_user)


def _parse_timestamp(value: str, field: str) -> datetime:
    """ISO 8601 có offset (DATA_CONTRACT mục 1), trả về giờ settings.timezone."""
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as e:
        raise ValueError(f"{field} không phải ISO 8601: {value!r}") from e
    if parsed.tzinfo is None:
        raise ValueError(f"{field} phải có múi giờ: {value!r}")
    return parsed.astimezone(ZoneInfo(settings.timezone))


def _is_hidden(name: str) -> bool:
    """_spark_metadata, _temporary, _SUCCESS, .crc, ... (DATA_CONTRACT mục 3.4)."""
    return name.startswith(("_", "."))


def _list(hdfs_client: InsecureClient, path: str, kind: str) -> list[str]:
    """Tên các mục không ẩn có type = kind ('DIRECTORY' hoặc 'FILE'), đã sắp xếp."""
    return sorted(
        name
        for name, status in hdfs_client.list(path, status=True)
        if status["type"] == kind and not _is_hidden(name)
    )


def _partition_value(name: str, key: str) -> str | None:
    prefix = f"{key}="
    return name[len(prefix):] if name.startswith(prefix) else None


def resolve_inputs(
    run_id: str | None, cutoff: str, hdfs_client: InsecureClient | None = None
) -> dict:
    """B1: chọn run_id, liệt kê part-file accepted đã commit (bỏ _spark_metadata, _temporary).

    - run_id None: lấy run_id mới nhất bắt đầu không sau cutoff và có part-file đến ngày cutoff,
      để chạy lại cutoff cũ không chọn nhầm run mới hơn. run_id có dạng run_YYYYMMDD_HHmmss_xxx
      (giờ settings.timezone, do producer sinh) nên so chuỗi là đủ.
    - Bỏ partition ingestion_date sau ngày của cutoff (giờ Asia/Ho_Chi_Minh). Lọc từng dòng theo
      processed_at ≤ cutoff là việc của build_snapshot.
    - Chỉ nhận file part-*: Spark ghi xong mới đổi tên từ _temporary ra, nên part-* là đã commit.
      Điều này chỉ đúng khi A5 ghi bằng foreachBatch (writer batch). Nếu đổi sang
      writeStream.format("csv") thì part-* nằm thẳng trong partition trước khi commit, phải đọc
      danh sách từ _spark_metadata thay vì liệt kê thư mục.

    Trả về {"run_id", "cutoff", "files"} cho XCom (DAG_FLOW.md mục 4), files sắp xếp cố định
    để chạy lại cùng cutoff cho cùng kết quả.
    """
    hdfs_client = hdfs_client or client()

    cutoff_local = _parse_timestamp(cutoff, "cutoff")
    cutoff_date = cutoff_local.date().isoformat()

    # Spark chưa ghi lần nào thì accepted/ chưa có: list() sẽ ném HdfsError khó đọc
    if hdfs_client.status(ACCEPTED_DIR, strict=False) is None:
        raise FileNotFoundError(f"Chưa có run_id nào: {ACCEPTED_DIR} chưa tồn tại")

    run_ids = [
        v for d in _list(hdfs_client, ACCEPTED_DIR, "DIRECTORY")
        if (v := _partition_value(d, "run_id"))
    ]
    if run_id is None:
        cutoff_run = cutoff_local.strftime("run_%Y%m%d_%H%M%S")
        for candidate in sorted(run_ids, reverse=True):
            # Bỏ hậu tố _xxx để run bắt đầu đúng giây cutoff vẫn được nhận
            if candidate[: len(cutoff_run)] > cutoff_run:
                continue
            if files := _committed_files(hdfs_client, candidate, cutoff_date):
                return {"run_id": candidate, "cutoff": cutoff, "files": files}
        raise FileNotFoundError(
            f"Chưa có run_id nào có part-file accepted đến {cutoff} trong {ACCEPTED_DIR}"
        )
    if run_id not in run_ids:
        raise FileNotFoundError(f"Không có run_id={run_id} trong {ACCEPTED_DIR}")

    files = _committed_files(hdfs_client, run_id, cutoff_date)
    if not files:
        raise FileNotFoundError(f"run_id={run_id} chưa có part-file accepted nào đến {cutoff_date}")
    return {"run_id": run_id, "cutoff": cutoff, "files": files}


def _committed_files(hdfs_client: InsecureClient, run_id: str, cutoff_date: str) -> list[str]:
    """part-file của run_id trong các partition ingestion_date ≤ cutoff_date, đã sắp xếp."""
    run_dir = f"{ACCEPTED_DIR}/run_id={run_id}"
    files: list[str] = []
    for d in _list(hdfs_client, run_dir, "DIRECTORY"):
        ingestion_date = _partition_value(d, "ingestion_date")
        if ingestion_date is None or ingestion_date > cutoff_date:
            continue
        part_dir = f"{run_dir}/{d}"
        files += [
            f"{part_dir}/{f}"
            for f in _list(hdfs_client, part_dir, "FILE")
            if f.startswith("part-")
        ]
        for batch_dir in _list(hdfs_client, part_dir, "DIRECTORY"):
            batch_id = _partition_value(batch_dir, "batch_id")
            if batch_id is None or not batch_id.isdecimal():
                continue
            batch_path = f"{part_dir}/{batch_dir}"
            files += [
                f"{batch_path}/{f}"
                for f in _list(hdfs_client, batch_path, "FILE")
                if f.startswith("part-")
            ]
    return files


def _amount_vnd(value: str) -> int:
    """amount_vnd là decimal(24,0): cộng bằng số nguyên để không sai số."""
    try:
        amount = Decimal(value)
        if amount == amount.to_integral_value():
            return int(amount)
    except (InvalidOperation, OverflowError, ValueError):
        pass
    raise ValueError(f"amount_vnd không phải số nguyên: {value!r}")


def _read_bytes(hdfs_client: InsecureClient, path: str) -> bytes:
    with hdfs_client.read(path) as reader:
        return reader.read()


def _csv_rows(content: bytes, columns: list[str], path: str) -> Iterator[dict[str, str]]:
    """Các dòng của file CSV, báo lỗi nếu header hoặc số cột không đúng columns."""
    reader = csv.reader(io.StringIO(content.decode("utf-8"), newline=""), strict=True)
    header = next(reader, None)
    if header is None:  # Spark có thể để lại part-file 0 byte
        return
    if header != columns:
        raise ValueError(f"{path}: header không đúng hợp đồng: {header}")
    for values in reader:
        if len(values) != len(columns):
            raise ValueError(
                f"{path}: dòng {reader.line_num} có {len(values)} cột, cần {len(columns)}"
            )
        yield dict(zip(columns, values, strict=True))


def _read_accepted(hdfs_client: InsecureClient, inputs: dict, cutoff: datetime) -> list[dict]:
    """Gộp part-file, bỏ dòng sau cutoff, mỗi event_id giữ bản có processed_at sớm nhất.

    Giữ bản sớm nhất để snapshot sau không đổi số tiền của giao dịch đã công bố.
    """
    kept: dict[str, tuple[datetime, dict]] = {}
    for path in inputs["files"]:
        ingestion_date = next(
            (v for d in path.split("/") if (v := _partition_value(d, "ingestion_date"))), None
        )
        if ingestion_date is None:
            raise ValueError(f"{path}: đường dẫn không có ingestion_date=")
        for row in _csv_rows(_read_bytes(hdfs_client, path), ACCEPTED_COLUMNS, path):
            event_id = row["event_id"]
            if not event_id:
                raise ValueError(f"{path}: có dòng thiếu event_id")
            if row["run_id"] != inputs["run_id"]:
                raise ValueError(f"{path}: event_id={event_id} thuộc run_id={row['run_id']!r}")
            processed_at = _parse_timestamp(row["processed_at"], "processed_at")
            if processed_at > cutoff:
                continue
            if event_id not in kept or processed_at < kept[event_id][0]:
                kept[event_id] = (processed_at, {**row, "ingestion_date": ingestion_date})
    # Thứ tự cố định, không phụ thuộc cách Spark chia part-file
    return sorted(
        (row for _, row in kept.values()),
        key=lambda r: (r["source_file_id"], int(r["source_row_number"])),
    )


def _summarize(content: bytes, path: str) -> dict:
    """Kiểm tra schema, event_id duy nhất và tính các số đối chiếu của manifest."""
    seen: set[str] = set()
    total = 0
    for row in _csv_rows(content, PUBLISHED_COLUMNS, path):
        if row["event_id"] in seen:
            raise ValueError(f"{path}: trùng event_id={row['event_id']}")
        seen.add(row["event_id"])
        total += _amount_vnd(row["amount_vnd"])
    return {
        "row_count": len(seen),
        "total_amount_vnd": str(total),
        "checksum_sha256": hashlib.sha256(content).hexdigest(),
    }


def build_snapshot(
    inputs: dict, snapshot_id: str, hdfs_client: InsecureClient | None = None
) -> dict:
    """B2–5: đọc, loại trùng event_id, kiểm tra, ghi 1 file CSV + manifest.json vào staging.

    inputs là kết quả của resolve_inputs. manifest.json ghi sau cùng, sau khi đọc lại CSV thấy
    khớp, nên staging có manifest là staging hoàn chỉnh. published_at để null, publish điền khi
    công bố. Trả về manifest.
    """
    staging = _staging_dir(snapshot_id)
    hdfs_client = hdfs_client or client()
    cutoff = _parse_timestamp(inputs["cutoff"], "cutoff")
    snapshot_cutoff = cutoff.isoformat()

    rows = _read_accepted(hdfs_client, inputs, cutoff)
    if not rows:
        raise ValueError(
            f"run_id={inputs['run_id']} không có giao dịch nào đến cutoff {snapshot_cutoff}"
        )

    buf = io.StringIO(newline="")
    writer = csv.DictWriter(buf, PUBLISHED_COLUMNS, lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow({**row, "snapshot_id": snapshot_id, "snapshot_cutoff": snapshot_cutoff})
    content = buf.getvalue().encode("utf-8")

    csv_path = f"{staging}/transactions.csv"
    summary = _summarize(content, csv_path)
    manifest = {
        "snapshot_id": snapshot_id,
        "run_id": inputs["run_id"],
        "snapshot_cutoff": snapshot_cutoff,
        "schema_version": SCHEMA_VERSION,
        **summary,
        "published_at": None,
    }

    hdfs_client.delete(staging, recursive=True)  # bản dở của lần chạy trước cùng snapshot_id
    hdfs_client.write(csv_path, data=content)
    _check(hdfs_client, csv_path, summary)
    hdfs_client.write(f"{staging}/manifest.json", data=_manifest_bytes(manifest))
    return manifest


def _staging_dir(snapshot_id: str) -> str:
    if not re.fullmatch(r"\d{8}_\d{6}", snapshot_id):
        raise ValueError(f"snapshot_id phải có dạng YYYYMMDD_HHmmss: {snapshot_id!r}")
    return f"{STAGING_DIR}/snapshot_id={snapshot_id}"


def _manifest_bytes(manifest: dict) -> bytes:
    return json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")


def _exists(hdfs_client: InsecureClient, path: str) -> bool:
    return hdfs_client.status(path, strict=False) is not None


def _check(hdfs_client: InsecureClient, csv_path: str, summary: dict) -> None:
    """Đọc lại csv_path, báo lỗi nếu số dòng, tổng VND hoặc checksum lệch summary."""
    if (stored := _summarize(_read_bytes(hdfs_client, csv_path), csv_path)) != summary:
        raise RuntimeError(f"{csv_path}: đọc lại không khớp, cần {summary}, được {stored}")


# (file công bố, bản trước) trong published/. Tên bản mới ghi tạm bắt đầu "_" để là file ẩn.
_PUBLISHED_FILES = [
    ("transactions.csv", "transactions.prev.csv"),
    ("manifest.json", "manifest.prev.json"),
]


def publish(snapshot_id: str, hdfs_client: InsecureClient | None = None) -> dict:
    """B6–8: chép sang snapshots/, đổi tên vào published/ (giữ transactions.prev.csv),
    đọc lại và đối chiếu với manifest.

    - Chỉ công bố staging có manifest.json (build_snapshot ghi sau cùng) và CSV khớp manifest.
    - Bản mới được ghi tạm vào published/_<tên>.new và đối chiếu trước khi đổi tên, nên khoảng
      published/ thiếu file chỉ là giữa 2 lệnh rename.
    - Lỗi sau khi đã đổi tên thì khôi phục từ *.prev.*: published/ vẫn là bản cũ hoàn chỉnh.
    - Staging giữ nguyên, nên retry task này với cùng snapshot_id vẫn chạy được. File trong
      published/ đã là bản này thì giữ nguyên, nên retry không đè mất *.prev.* thật.

    Trả về manifest đã điền published_at.
    """
    staging = _staging_dir(snapshot_id)
    hdfs_client = hdfs_client or client()

    manifest_path = f"{staging}/manifest.json"
    if not _exists(hdfs_client, manifest_path):
        raise FileNotFoundError(f"{manifest_path} chưa có: staging chưa dựng xong")
    manifest = json.loads(_read_bytes(hdfs_client, manifest_path))
    if manifest.get("snapshot_id") != snapshot_id:
        raise ValueError(f"{manifest_path}: snapshot_id={manifest.get('snapshot_id')!r}")
    summary = {k: manifest[k] for k in ("row_count", "total_amount_vnd", "checksum_sha256")}

    staging_csv = f"{staging}/transactions.csv"
    content = _read_bytes(hdfs_client, staging_csv)
    if (stored := _summarize(content, staging_csv)) != summary:
        raise RuntimeError(f"{staging_csv}: không khớp manifest, cần {summary}, được {stored}")

    # Công bố lại đúng snapshot đang công bố (retry) thì giữ published_at cũ, để manifest mới
    # trùng từng byte với bản đang có và không bị đẩy sang *.prev.*
    published_at = _published_at_if_current(hdfs_client, snapshot_id, summary)
    manifest = {
        **manifest,
        "published_at": published_at
        or datetime.now(ZoneInfo(settings.timezone)).isoformat(timespec="seconds"),
    }
    new_files = {"transactions.csv": content, "manifest.json": _manifest_bytes(manifest)}

    # B6: lưu lịch sử
    history = f"{SNAPSHOTS_DIR}/snapshot_id={snapshot_id}"
    for name, data in new_files.items():
        hdfs_client.write(f"{history}/{name}", data=data, overwrite=True)
    _check(hdfs_client, f"{history}/transactions.csv", summary)

    swapped: list[str] = []
    try:
        # B7: ghi tạm, đối chiếu, rồi mới đổi tên
        for name, data in new_files.items():
            hdfs_client.write(f"{PUBLISHED_DIR}/_{name}.new", data=data, overwrite=True)
        _check(hdfs_client, f"{PUBLISHED_DIR}/_transactions.csv.new", summary)

        for name, prev in _PUBLISHED_FILES:
            current, previous = f"{PUBLISHED_DIR}/{name}", f"{PUBLISHED_DIR}/{prev}"
            # Đã là bản này (retry sau khi thành công, hoặc sau khi chết giữa 2 lần đổi tên):
            # giữ nguyên, không đẩy sang *.prev.* kẻo mất bản trước thật
            has_current = _exists(hdfs_client, current)
            if has_current and _read_bytes(hdfs_client, current) == new_files[name]:
                hdfs_client.delete(f"{PUBLISHED_DIR}/_{name}.new")
                continue
            if has_current:
                hdfs_client.delete(previous)
                hdfs_client.rename(current, previous)
            # Thêm trước khi rename: rename lỗi nhưng đã đổi tên thì khôi phục vẫn xóa được
            swapped.append(name)
            hdfs_client.rename(f"{PUBLISHED_DIR}/_{name}.new", current)

        # B8: đọc lại bản đã công bố
        _check(hdfs_client, f"{PUBLISHED_DIR}/transactions.csv", summary)
        published_manifest = json.loads(_read_bytes(hdfs_client, f"{PUBLISHED_DIR}/manifest.json"))
        if published_manifest != manifest:
            raise RuntimeError(f"{PUBLISHED_DIR}/manifest.json: đọc lại không khớp")
    except Exception:
        _rollback(hdfs_client, swapped)
        raise
    return manifest


def _published_at_if_current(
    hdfs_client: InsecureClient, snapshot_id: str, summary: dict
) -> str | None:
    """published_at của published/manifest.json nếu nó đã là snapshot_id với cùng nội dung."""
    path = f"{PUBLISHED_DIR}/manifest.json"
    if not _exists(hdfs_client, path):
        return None
    try:
        current = json.loads(_read_bytes(hdfs_client, path))
    except ValueError:  # manifest hỏng thì coi như bản khác, công bố bình thường
        return None
    if current.get("snapshot_id") != snapshot_id or any(
        current.get(k) != v for k, v in summary.items()
    ):
        return None
    return current.get("published_at")


def _rollback(hdfs_client: InsecureClient, swapped: list[str]) -> None:
    """Bỏ bản mới đã đổi tên vào published/, đưa *.prev.* về lại tên công bố."""
    for name, prev in _PUBLISHED_FILES:
        current, previous = f"{PUBLISHED_DIR}/{name}", f"{PUBLISHED_DIR}/{prev}"
        if name in swapped:
            hdfs_client.delete(current)
        if not _exists(hdfs_client, current) and _exists(hdfs_client, previous):
            hdfs_client.rename(previous, current)
        hdfs_client.delete(f"{PUBLISHED_DIR}/_{name}.new")
