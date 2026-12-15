"""Tạo snapshot CSV trên HDFS cho Power BI lúc 00:30 mỗi ngày (Asia/Ho_Chi_Minh)."""

from __future__ import annotations

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param


@dag(
    dag_id="report_snapshot_daily",
    schedule="30 0 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    # Retry build_snapshot sinh snapshot_id mới; publish dùng id lấy từ XCom nên vẫn khớp.
    default_args={"retries": 2, "retry_delay": pendulum.duration(seconds=30)},
    params={"run_id": Param(None, type=["null", "string"])},
    tags=["credit_card"],
)
def report_snapshot_daily():
    @task
    def resolve_inputs(
        params=None, dag_run=None, logical_date=None, data_interval_end=None
    ) -> dict:
        from export.snapshot import resolve_inputs as f

        # Trigger tay: data_interval_end là mốc 00:30 gần nhất, sẽ bỏ sót dữ liệu xử lý sau đó.
        # logical_date của lần trigger tay = lúc trigger, cố định khi retry.
        cutoff = logical_date if dag_run.run_type == "manual" else data_interval_end
        return f(params.get("run_id"), cutoff.isoformat())

    @task
    def build_snapshot(inputs: dict) -> str:
        from export.snapshot import build_snapshot as f

        snapshot_id = pendulum.now("Asia/Ho_Chi_Minh").format("YYYYMMDD_HHmmss")
        f(inputs, snapshot_id)
        return snapshot_id

    @task
    def publish(snapshot_id: str) -> None:
        from export.snapshot import publish as f

        f(snapshot_id)

    publish(build_snapshot(resolve_inputs()))


report_snapshot_daily()
