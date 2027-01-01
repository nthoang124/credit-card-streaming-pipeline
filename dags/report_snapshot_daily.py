"""Tạo snapshot CSV trên HDFS cho Power BI lúc 00:30 mỗi ngày (Asia/Ho_Chi_Minh).

Luồng 5 bước theo Best Practices (Seminar 2):
  wait_for_data_ready (PythonSensor: Kafka offset vs Spark HDFS checkpoint + readiness manifest)
    -> resolve_inputs (chọn run_id và liệt kê part-file đã commit)
    -> build_snapshot (compaction 1 CSV + loại trùng event_id + SHA-256 ở staging/)
    -> reconcile_gate (đối soát 3 chiều Count + Sum USD/VND + 2-way ID; CHẶN nếu lệch)
    -> publish (lưu lịch sử snapshots/ + đổi tên nguyên tử vào published/ giữ *.prev.*)
"""

from __future__ import annotations

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.sensors.python import PythonSensor


def _poke_data_ready(params: dict | None = None, **_: object) -> bool:
    from export.readiness import is_data_ready

    cfg_params = params or {}
    return is_data_ready(
        run_id=cfg_params.get("run_id"),
        skip=bool(cfg_params.get("skip_readiness_sensor", False)),
    )


@dag(
    dag_id="report_snapshot_daily",
    schedule="30 0 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    # Retry build_snapshot sinh snapshot_id mới; reconcile_gate & publish dùng id từ XCom nên khớp.
    default_args={"retries": 2, "retry_delay": pendulum.duration(seconds=30)},
    params={
        "run_id": Param(None, type=["null", "string"]),
        "skip_readiness_sensor": Param(False, type="boolean"),
        "skip_reconcile_gate": Param(False, type="boolean"),
    },
    tags=["credit_card"],
)
def report_snapshot_daily():
    wait_for_data_ready = PythonSensor(
        task_id="wait_for_data_ready",
        python_callable=_poke_data_ready,
        poke_interval=10,
        timeout=300,
        mode="reschedule",
    )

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
    def reconcile_gate(inputs: dict, snapshot_id: str, params=None) -> str:
        from export.readiness import verify_reconciliation_gate

        cfg_params = params or {}
        verify_reconciliation_gate(
            inputs["run_id"],
            snapshot_id,
            skip=bool(cfg_params.get("skip_reconcile_gate", False)),
        )
        return snapshot_id

    @task
    def publish(snapshot_id: str) -> None:
        from common.alerts import notify_snapshot_published
        from export.snapshot import publish as f

        manifest = f(snapshot_id)
        notify_snapshot_published(manifest)

    inputs = resolve_inputs()
    wait_for_data_ready >> inputs
    snapshot_id = build_snapshot(inputs)
    verified_id = reconcile_gate(inputs, snapshot_id)
    publish(verified_id)


report_snapshot_daily()
