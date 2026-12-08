"""Tạo snapshot CSV công bố cho Power BI (mục 10). (Chủ trì: D)

Mỗi hàm tương ứng 1 task trong DAG report_snapshot_daily. TODO cho D: cài đặt từng bước.
Đọc/ghi HDFS qua WebHDFS (thư viện `hdfs`), không cần Hadoop client trong Airflow.
"""

from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

from hdfs import InsecureClient

from common.config import settings

ACCEPTED_DIR = settings.hdfs_path("processed", "accepted")
PUBLISHED_DIR = settings.hdfs_path("reports", "published")


def client() -> InsecureClient:
    return InsecureClient(settings.webhdfs_url, user=settings.hdfs_user)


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

    cutoff_dt = datetime.fromisoformat(cutoff.replace("Z", "+00:00"))
    if cutoff_dt.tzinfo is None:
        raise ValueError(f"cutoff phải có múi giờ: {cutoff!r}")
    cutoff_local = cutoff_dt.astimezone(ZoneInfo(settings.timezone))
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
    return files


def build_snapshot(inputs: dict, snapshot_id: str) -> dict:
    """B2–5: đọc, loại trùng event_id, kiểm tra, ghi 1 file CSV + manifest.json vào staging."""
    raise NotImplementedError


def publish(snapshot_id: str) -> None:
    """B6–8: chép sang snapshots/, đổi tên vào published/ (giữ transactions.prev.csv),
    đọc lại và đối chiếu với manifest."""
    raise NotImplementedError
