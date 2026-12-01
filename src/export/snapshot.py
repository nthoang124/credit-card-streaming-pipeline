"""Tạo snapshot CSV công bố cho Power BI (mục 10). (Chủ trì: D)

Mỗi hàm tương ứng 1 task trong DAG report_snapshot_daily. TODO cho D: cài đặt từng bước.
Đọc/ghi HDFS qua WebHDFS (thư viện `hdfs`), không cần Hadoop client trong Airflow.
"""

from __future__ import annotations

from hdfs import InsecureClient

from common.config import settings

PUBLISHED_DIR = settings.hdfs_path("reports", "published")


def client() -> InsecureClient:
    return InsecureClient(settings.webhdfs_url, user=settings.hdfs_user)


def resolve_inputs(run_id: str | None, cutoff: str) -> dict:
    """B1: chọn run_id, liệt kê part-file accepted đã commit (bỏ _spark_metadata, _temporary)."""
    raise NotImplementedError


def build_snapshot(inputs: dict, snapshot_id: str) -> dict:
    """B2–5: đọc, loại trùng event_id, kiểm tra, ghi 1 file CSV + manifest.json vào staging."""
    raise NotImplementedError


def publish(snapshot_id: str) -> None:
    """B6–8: chép sang snapshots/, đổi tên vào published/ (giữ transactions.prev.csv),
    đọc lại và đối chiếu với manifest."""
    raise NotImplementedError
