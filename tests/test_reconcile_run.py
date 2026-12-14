from __future__ import annotations

import io
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from common.config import Settings
from scripts.reconcile_run import (
    KafkaSummary,
    format_markdown_table,
    read_producer_log,
    reconcile_run,
    scan_kafka_run,
)


class FakeHdfsTree:
    """Mô phỏng cây thư mục + file WebHDFS trên bộ nhớ (hỗ trợ lồng nhiều cấp như A5)."""

    def __init__(self, files: dict[str, str]) -> None:
        self.files = {k.rstrip("/"): v for k, v in files.items()}

    def _children(self, path: str) -> dict[str, str]:
        prefix = path.rstrip("/") + "/"
        children: dict[str, str] = {}
        for full_path in self.files:
            if not full_path.startswith(prefix):
                continue
            rest = full_path[len(prefix) :]
            head, sep, _ = rest.partition("/")
            if sep:
                children[head] = "DIRECTORY"
            else:
                children.setdefault(head, "FILE")
        return children

    def status(self, path: str, strict: bool = True) -> dict[str, Any] | None:
        clean = path.rstrip("/")
        if clean in self.files:
            return {"type": "FILE", "length": len(self.files[clean])}
        if self._children(clean):
            return {"type": "DIRECTORY"}
        if strict:
            raise FileNotFoundError(clean)
        return None

    def list(self, path: str, status: bool = False) -> list[Any]:
        children = self._children(path)
        if status:
            return [(name, {"type": kind}) for name, kind in sorted(children.items())]
        return sorted(children.keys())

    def read(self, path: str, encoding: str = "utf-8") -> io.StringIO:
        return io.StringIO(self.files[path.rstrip("/")])


def _write_producer_log(log_dir: Path, run_id: str, entries: list[dict[str, Any]]) -> None:
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / f"producer_{run_id}.jsonl"
    log_path.write_text(
        "\n".join(json.dumps(e, ensure_ascii=False) for e in entries) + "\n",
        encoding="utf-8",
    )


def test_reconcile_run_passes_all_invariants_and_ignores_staging(tmp_path: Path) -> None:
    run_id = "run_20261214_080000_ab12cd"
    log_dir = tmp_path / "logs"
    _write_producer_log(
        log_dir,
        run_id,
        [
            {
                "type": "run_start",
                "run_id": run_id,
                "source_file_id": "abc123",
                "csv_path": "a.csv",
            },
            {
                "type": "skipped_row",
                "run_id": run_id,
                "source_row_number": 2,
                "reason": "sai số cột",
            },
            {
                "type": "run_summary",
                "run_id": run_id,
                "source_file_id": "abc123",
                "rows_read": 5,
                "events_sent": 4,
                "rows_skipped": 1,
                "delivery_errors": 0,
                "interrupted": False,
            },
        ],
    )

    acc_dir = f"/credit_card/processed/accepted/run_id={run_id}/ingestion_date=2026-12-14"
    fraud_dir = f"/credit_card/audit/fraud/run_id={run_id}/ingestion_date=2026-12-14"
    rej_dir = f"/credit_card/audit/rejected/run_id={run_id}/ingestion_date=2026-12-14"
    hdfs = FakeHdfsTree(
        {
            f"{acc_dir}/batch_id=0/part-00000.csv": (
                "event_id,run_id,amount_usd,amount_vnd\n"
                f"ev1,{run_id},10.00,259000\n"
                f"ev2,{run_id},-5.00,-129500\n"
            ),
            # File _SUCCESS và thư mục .staging phải bị bỏ qua hoàn toàn
            f"{acc_dir}/batch_id=0/_SUCCESS": "",
            f"{acc_dir}/batch_id=1.staging/part-00000.csv": (
                f"event_id,run_id,amount_usd,amount_vnd\nev_tmp,{run_id},99.00,999999\n"
            ),
            f"{fraud_dir}/batch_id=0/part-00000.csv": (
                f"event_id,run_id,is_fraud\nev3,{run_id},true\n"
            ),
            f"{rej_dir}/batch_id=0/part-00000.csv": (
                f"event_id,run_id,reason_code\nev4,{run_id},SOURCE_ERROR\n"
            ),
        }
    )

    # Giả lập Kafka có 5 delivery (ev1 bị retry lặp 1 lần) nhưng chỉ có 4 event_id logic
    def _fake_kafka(_run_id: str) -> tuple[KafkaSummary, set[str]]:
        return (
            KafkaSummary(
                topic="credit_card.transactions.v1",
                deliveries=5,
                unique_event_ids=4,
                duplicate_deliveries=1,
                missing_event_id_count=0,
            ),
            {"ev1", "ev2", "ev3", "ev4"},
        )

    report = reconcile_run(
        run_id,
        cfg=Settings(hdfs_base_path="/credit_card"),
        log_dir=log_dir,
        hdfs_client=hdfs,
        kafka_scanner=_fake_kafka,
    )

    assert report.all_passed is True
    assert report.producer_log.rows_read == 5
    assert report.producer_log.rows_skipped == 1
    assert report.kafka.deliveries == 5
    assert report.kafka.unique_event_ids == 4
    assert report.kafka.duplicate_deliveries == 1
    assert report.hdfs_accepted.unique_event_ids == 2
    assert report.hdfs_accepted.total_amount_usd == "5.00"
    assert report.hdfs_accepted.total_amount_vnd == "129500"
    assert report.hdfs_fraud.unique_event_ids == 1
    assert report.hdfs_rejected.unique_event_ids == 1
    assert report.hdfs_rejected.reason_breakdown == {"SOURCE_ERROR": 1}
    assert report.hdfs_total_unique_events == 4

    md = format_markdown_table(report)
    assert run_id in md
    assert "KHỚP TOÀN BỘ (PASS)" in md


def test_reconcile_run_detects_missing_event_and_cross_branch_overlap(tmp_path: Path) -> None:
    run_id = "run_mismatch"
    acc_dir = f"/credit_card/processed/accepted/run_id={run_id}/ingestion_date=2026-12-14"
    fraud_dir = f"/credit_card/audit/fraud/run_id={run_id}/ingestion_date=2026-12-14"
    hdfs = FakeHdfsTree(
        {
            f"{acc_dir}/batch_id=0/part-00000.csv": (
                f"event_id,run_id,amount_usd,amount_vnd\nev1,{run_id},10.00,259000\n"
            ),
            f"{fraud_dir}/batch_id=0/part-00000.csv": (
                f"event_id,run_id,is_fraud\nev1,{run_id},true\n"
            ),
        }
    )

    def _fake_kafka(_run_id: str) -> tuple[KafkaSummary, set[str]]:
        return (
            KafkaSummary(
                topic="credit_card.transactions.v1",
                deliveries=2,
                unique_event_ids=2,
                duplicate_deliveries=0,
                missing_event_id_count=0,
            ),
            {"ev1", "ev_missing"},
        )

    report = reconcile_run(
        run_id,
        cfg=Settings(hdfs_base_path="/credit_card"),
        log_dir=tmp_path / "no_logs",
        hdfs_client=hdfs,
        kafka_scanner=_fake_kafka,
    )

    assert report.producer_log.found is False
    assert report.all_passed is False
    assert report.cross_branch_overlaps == 1
    assert report.invariants["single_final_status_per_event"] is False
    assert report.missing_in_hdfs_count == 1
    assert report.missing_in_hdfs_sample == ["ev_missing"]
    assert report.invariants["kafka_logical_equals_hdfs_total"] is False


def test_scan_kafka_run_filters_by_run_id_and_counts_duplicates() -> None:
    class FakeMsg:
        def __init__(self, payload: bytes, offset: int) -> None:
            self._payload = payload
            self._offset = offset

        def error(self) -> None:
            return None

        def value(self) -> bytes:
            return self._payload

        def offset(self) -> int:
            return self._offset

    class FakeConsumer:
        def __init__(self, _conf: dict[str, Any]) -> None:
            self._partitions = {
                0: [
                    FakeMsg(json.dumps({"run_id": "r1", "event_id": "e1"}).encode(), 0),
                    FakeMsg(json.dumps({"run_id": "r2", "event_id": "other"}).encode(), 1),
                    FakeMsg(json.dumps({"run_id": "r1", "event_id": "e1"}).encode(), 2),
                ],
                1: [
                    FakeMsg(json.dumps({"run_id": "r1", "event_id": "e2"}).encode(), 0),
                ],
            }
            self._queue: list[FakeMsg] = []

        def list_topics(self, topic: str, timeout: float = 10.0) -> Any:
            return SimpleNamespace(
                topics={topic: SimpleNamespace(error=None, partitions={0: None, 1: None})}
            )

        def get_watermark_offsets(self, tp: Any, timeout: float = 10.0) -> tuple[int, int]:
            msgs = self._partitions[tp.partition]
            return (0, len(msgs))

        def assign(self, tps: list[Any]) -> None:
            self._queue = list(self._partitions[tps[0].partition])

        def poll(self, timeout: float = 1.0) -> Any:
            return self._queue.pop(0) if self._queue else None

        def close(self) -> None:
            return None

    summary, event_ids = scan_kafka_run(
        "r1",
        cfg=Settings(kafka_topic="credit_card.transactions.v1"),
        consumer_factory=FakeConsumer,
    )
    assert summary.deliveries == 3
    assert summary.unique_event_ids == 2
    assert summary.duplicate_deliveries == 1
    assert event_ids == {"e1", "e2"}


def test_read_producer_log_missing_file_returns_not_found(tmp_path: Path) -> None:
    res = read_producer_log("run_unknown", tmp_path)
    assert res.found is False
    assert res.rows_read == 0
