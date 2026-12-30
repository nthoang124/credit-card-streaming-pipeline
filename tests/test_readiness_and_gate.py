"""Unit test cho Data Readiness Sensor (Nguyên tắc 5) & Reconciliation Gate (Nguyên tắc 6)."""

from __future__ import annotations

import csv
import io
import json
from datetime import datetime
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from common.config import Settings
from common.schemas import ACCEPTED_COLUMNS, FRAUD_COLUMNS, REJECTED_COLUMNS
from export.readiness import (
    KafkaRunSnapshot,
    ReconciliationGateError,
    check_data_readiness,
    is_data_ready,
    read_spark_committed_offsets,
    verify_reconciliation_gate,
)

RUN_ID = "run_20261230_003000_sem2"
SNAP_ID = "20261230_003100"
CUTOFF = "2026-12-30T00:30:00+07:00"
FIXED_NOW = datetime(2026, 12, 30, 0, 31, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))


class InMemoryHdfs:
    """WebHDFS giả trên bộ nhớ hỗ trợ cả read/write/list/status."""

    def __init__(self, files: dict[str, str | bytes] | None = None) -> None:
        self.files: dict[str, bytes] = {}
        for k, v in (files or {}).items():
            self.files[k.rstrip("/")] = v.encode("utf-8") if isinstance(v, str) else v

    def _children(self, path: str) -> dict[str, str]:
        prefix = path.rstrip("/") + "/"
        children: dict[str, str] = {}
        for full_path in self.files:
            if not full_path.startswith(prefix):
                continue
            head, sep, _ = full_path[len(prefix) :].partition("/")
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

    def read(self, path: str, encoding: str | None = None) -> io.StringIO | io.BytesIO:
        raw = self.files[path.rstrip("/")]
        if encoding is not None:
            return io.StringIO(raw.decode(encoding))
        return io.BytesIO(raw)

    def write(self, path: str, data: bytes | str, overwrite: bool = False) -> None:
        clean = path.rstrip("/")
        if not overwrite and clean in self.files:
            raise FileExistsError(clean)
        self.files[clean] = data.encode("utf-8") if isinstance(data, str) else data


def _csv_text(columns: list[str], rows: list[dict[str, str]]) -> str:
    buf = io.StringIO(newline="")
    writer = csv.DictWriter(buf, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow({c: row.get(c, "") for c in columns})
    return buf.getvalue()


def _offset_file_content(topic: str, offsets: dict[int, int]) -> str:
    payload = {topic: {str(k): v for k, v in offsets.items()}}
    return "v1\n{\"batchWatermarkMs\":0}\n" + json.dumps(payload) + "\n"


def _cfg() -> Settings:
    return Settings(
        kafka_topic="credit_card.transactions.v1",
        hdfs_base_path="/credit_card",
        timezone="Asia/Ho_Chi_Minh",
    )


# ---------------------------------------------------------------------------
# Nguyên tắc 5: Data Readiness (Kafka offset vs Spark HDFS checkpoint + Manifest)
# ---------------------------------------------------------------------------


def _part_path(branch_dir: str, batch_id: int = 1) -> str:
    return (
        f"/credit_card/{branch_dir}/run_id={RUN_ID}"
        f"/ingestion_date=2026-12-30/batch_id={batch_id}/part-00000.csv"
    )


def test_readiness_waits_when_spark_lags_behind_kafka() -> None:
    """Slide 8: Kafka=1000, Spark committed=900 -> lag=100 -> Sensor trả False (WAITING)."""
    cfg = _cfg()
    cp = "/credit_card/checkpoints/transactions_v1"
    hdfs = InMemoryHdfs(
        {
            f"{cp}/commits/5": "v1\n{}\n",
            f"{cp}/offsets/5": _offset_file_content(cfg.kafka_topic, {0: 500, 1: 400, 2: 0}),
            _part_path("processed/accepted", 5): "event_id\ne1\n",
        }
    )

    report = check_data_readiness(
        run_id=RUN_ID,
        cfg=cfg,
        hdfs_client=hdfs,
        kafka_watermarks_fn=lambda: {0: 600, 1: 400, 2: 0},
        now_fn=lambda _: FIXED_NOW,
    )

    assert report.status == "WAITING"
    assert report.committed_batch_id == 5
    assert report.expected == 1000
    assert report.processed == 900
    assert report.total_lag == 100
    assert report.lag_by_partition == {"0": 100, "1": 0, "2": 0}
    assert is_data_ready(
        run_id=RUN_ID,
        cfg=cfg,
        hdfs_client=hdfs,
        kafka_watermarks_fn=lambda: {0: 600, 1: 400, 2: 0},
    ) is False

    manifest = json.loads(hdfs.files["/credit_card/reports/readiness/latest.json"].decode("utf-8"))
    assert manifest["status"] == "WAITING"
    assert manifest["total_lag"] == 100


def test_readiness_ignores_uncommitted_spark_offset_batch() -> None:
    """Spark đang chạy dở batch 6 (có offsets/6 nhưng chưa có commits/6) -> chỉ tin batch 5."""
    cfg = _cfg()
    cp = "/credit_card/checkpoints/transactions_v1"
    hdfs = InMemoryHdfs(
        {
            f"{cp}/commits/5": "v1\n{}\n",
            f"{cp}/offsets/5": _offset_file_content(cfg.kafka_topic, {0: 500, 1: 400}),
            f"{cp}/offsets/6": _offset_file_content(cfg.kafka_topic, {0: 600, 1: 400}),
        }
    )

    batch_id, committed = read_spark_committed_offsets(hdfs, cfg=cfg)
    assert batch_id == 5
    assert committed == {0: 500, 1: 400}


def test_readiness_returns_ready_when_lag_zero_and_accepted_committed() -> None:
    """Slide 8: Kafka=1000, Spark committed=1000 -> lag=0 + có part-file -> READY."""
    cfg = _cfg()
    cp = "/credit_card/checkpoints/transactions_v1"
    hdfs = InMemoryHdfs(
        {
            f"{cp}/commits/6": "v1\n{}\n",
            f"{cp}/offsets/6": _offset_file_content(cfg.kafka_topic, {0: 600, 1: 400, 2: 0}),
            _part_path("processed/accepted", 6): "event_id\ne1\n",
        }
    )

    assert is_data_ready(
        run_id=RUN_ID,
        cfg=cfg,
        hdfs_client=hdfs,
        kafka_watermarks_fn=lambda: {0: 600, 1: 400, 2: 0},
    ) is True

    manifest = json.loads(hdfs.files["/credit_card/reports/readiness/latest.json"].decode("utf-8"))
    assert manifest["status"] == "READY"
    assert manifest["total_lag"] == 0
    assert manifest["expected"] == 1000
    assert manifest["processed"] == 1000


def test_readiness_waits_when_run_id_has_no_accepted_files_yet() -> None:
    cfg = _cfg()
    cp = "/credit_card/checkpoints/transactions_v1"
    hdfs = InMemoryHdfs(
        {
            f"{cp}/commits/1": "v1\n{}\n",
            f"{cp}/offsets/1": _offset_file_content(cfg.kafka_topic, {0: 10}),
        }
    )
    report = check_data_readiness(
        run_id=RUN_ID,
        cfg=cfg,
        hdfs_client=hdfs,
        kafka_watermarks_fn=lambda: {0: 10},
        now_fn=lambda _: FIXED_NOW,
    )
    assert report.status == "WAITING"
    assert report.has_accepted_files is False


def test_readiness_skip_returns_true_without_touching_external_services() -> None:
    assert is_data_ready(run_id=RUN_ID, skip=True) is True


# ---------------------------------------------------------------------------
# Nguyên tắc 6: Reconciliation Gate 3 chiều (Count + Sum + 2-way ID) & Audit Log
# ---------------------------------------------------------------------------


def _build_matching_hdfs() -> InMemoryHdfs:
    acc_csv = _csv_text(
        ACCEPTED_COLUMNS,
        [
            {
                "event_id": "TX001",
                "run_id": RUN_ID,
                "amount_usd": "100.00",
                "amount_vnd": "2500000",
                "processed_at": "2026-12-30T00:10:00+07:00",
            },
            {
                "event_id": "TX002",
                "run_id": RUN_ID,
                "amount_usd": "200.00",
                "amount_vnd": "5000000",
                "processed_at": "2026-12-30T00:15:00+07:00",
            },
        ],
    )
    fraud_csv = _csv_text(
        FRAUD_COLUMNS,
        [
            {
                "event_id": "TX004",
                "run_id": RUN_ID,
                "amount_usd": "150.00",
                "processed_at": "2026-12-30T00:16:00+07:00",
            },
        ],
    )
    rej_csv = _csv_text(
        REJECTED_COLUMNS,
        [
            {
                "event_id": "TX005",
                "run_id": RUN_ID,
                "amount_usd": "300.00",
                "reason_code": "SOURCE_ERROR",
                "processed_at": "2026-12-30T00:17:00+07:00",
            },
        ],
    )
    staging_manifest = {
        "snapshot_id": SNAP_ID,
        "run_id": RUN_ID,
        "snapshot_cutoff": CUTOFF,
        "schema_version": 1,
        "row_count": 2,
        "total_amount_vnd": "7500000",
        "checksum_sha256": "abc",
        "published_at": None,
    }
    return InMemoryHdfs(
        {
            _part_path("processed/accepted"): acc_csv,
            _part_path("audit/fraud"): fraud_csv,
            _part_path("audit/rejected"): rej_csv,
            f"/credit_card/reports/staging/snapshot_id={SNAP_ID}/manifest.json": (
                json.dumps(staging_manifest)
            ),
        }
    )


def _matching_kafka(_: str) -> KafkaRunSnapshot:
    return KafkaRunSnapshot(
        topic="credit_card.transactions.v1",
        deliveries=4,
        event_ids={"TX001", "TX002", "TX004", "TX005"},
        missing_event_id_count=0,
        valid_amount_usd_by_id={
            "TX001": Decimal("100.00"),
            "TX002": Decimal("200.00"),
            "TX004": Decimal("150.00"),
            "TX005": Decimal("300.00"),
        },
    )


def test_reconcile_gate_passes_3_way_count_sum_id_and_writes_audit_log() -> None:
    hdfs = _build_matching_hdfs()
    audit = verify_reconciliation_gate(
        RUN_ID,
        SNAP_ID,
        cfg=_cfg(),
        hdfs_client=hdfs,
        kafka_scanner=_matching_kafka,
        now_fn=lambda _: FIXED_NOW,
    )

    assert audit["status"] == "PASS"
    assert all(audit["invariants"].values())
    assert audit["sums"]["kafka_valid_amount_usd"] == "750.00"
    assert audit["sums"]["hdfs_valid_amount_usd"] == "750.00"
    audit_path = f"/credit_card/audit/reconciliation/snapshot_id={SNAP_ID}.json"
    assert audit_path in hdfs.files
    saved = json.loads(hdfs.files[audit_path].decode("utf-8"))
    assert saved["status"] == "PASS"


def test_reconcile_gate_blocks_when_transaction_missing_in_hdfs() -> None:
    """Slide 9: thiếu TX004 ($150) ở đích -> CHẶN công bố và ghi audit BLOCKED."""
    hdfs = _build_matching_hdfs()
    del hdfs.files[
        f"/credit_card/audit/fraud/run_id={RUN_ID}/ingestion_date=2026-12-30/batch_id=1/part-00000.csv"
    ]

    with pytest.raises(ReconciliationGateError, match="CHẶN CÔNG BỐ"):
        verify_reconciliation_gate(
            RUN_ID,
            SNAP_ID,
            cfg=_cfg(),
            hdfs_client=hdfs,
            kafka_scanner=_matching_kafka,
            now_fn=lambda _: FIXED_NOW,
        )

    audit_path = f"/credit_card/audit/reconciliation/snapshot_id={SNAP_ID}.json"
    saved = json.loads(hdfs.files[audit_path].decode("utf-8"))
    assert saved["status"] == "BLOCKED"
    assert saved["missing_in_hdfs_sample"] == ["TX004"]
    assert saved["invariants"]["two_way_id_match_kafka_hdfs"] is False
    assert saved["invariants"]["sum_usd_matches_source_to_target"] is False


def test_reconcile_gate_blocks_id_swap_trap_even_when_count_and_sum_match() -> None:
    """Bẫy Slide 9 của thầy: TX004 bị đổi nhầm thành TX999 -> Count & Sum vẫn đúng, 2-way ID bắt!"""
    hdfs = _build_matching_hdfs()
    fraud_path = _part_path("audit/fraud")
    mutated = hdfs.files[fraud_path].decode("utf-8").replace("TX004", "TX999")
    hdfs.files[fraud_path] = mutated.encode("utf-8")

    with pytest.raises(ReconciliationGateError, match="two_way_id_match_kafka_hdfs"):
        verify_reconciliation_gate(
            RUN_ID,
            SNAP_ID,
            cfg=_cfg(),
            hdfs_client=hdfs,
            kafka_scanner=_matching_kafka,
            now_fn=lambda _: FIXED_NOW,
        )

    audit = json.loads(
        hdfs.files[f"/credit_card/audit/reconciliation/snapshot_id={SNAP_ID}.json"].decode("utf-8")
    )
    assert audit["invariants"]["count_matches_source_to_target"] is True
    assert audit["invariants"]["sum_usd_matches_source_to_target"] is True
    assert audit["invariants"]["two_way_id_match_kafka_hdfs"] is False
    assert audit["missing_in_hdfs_sample"] == ["TX004"]
    assert audit["extra_in_hdfs_sample"] == ["TX999"]


def test_reconcile_gate_blocks_when_sum_usd_mutated_with_same_ids() -> None:
    """Cùng số lượng và cùng ID, nhưng số tiền bị sửa lệch $1 -> Sum USD check bắt & CHẶN."""
    hdfs = _build_matching_hdfs()
    acc_path = _part_path("processed/accepted")
    mutated = hdfs.files[acc_path].decode("utf-8").replace("100.00", "99.00")
    hdfs.files[acc_path] = mutated.encode("utf-8")

    with pytest.raises(ReconciliationGateError, match="sum_usd_matches_source_to_target"):
        verify_reconciliation_gate(
            RUN_ID,
            SNAP_ID,
            cfg=_cfg(),
            hdfs_client=hdfs,
            kafka_scanner=_matching_kafka,
            now_fn=lambda _: FIXED_NOW,
        )


def test_reconcile_gate_blocks_when_staging_manifest_mismatches_accepted() -> None:
    hdfs = _build_matching_hdfs()
    m_path = f"/credit_card/reports/staging/snapshot_id={SNAP_ID}/manifest.json"
    bad = json.loads(hdfs.files[m_path].decode("utf-8"))
    bad["total_amount_vnd"] = "7499999"
    hdfs.files[m_path] = json.dumps(bad).encode("utf-8")

    with pytest.raises(ReconciliationGateError, match="staging_snapshot_matches_accepted"):
        verify_reconciliation_gate(
            RUN_ID,
            SNAP_ID,
            cfg=_cfg(),
            hdfs_client=hdfs,
            kafka_scanner=_matching_kafka,
            now_fn=lambda _: FIXED_NOW,
        )


def test_reconcile_gate_skip_returns_skipped() -> None:
    res = verify_reconciliation_gate(RUN_ID, SNAP_ID, skip=True)
    assert res["status"] == "SKIPPED"
