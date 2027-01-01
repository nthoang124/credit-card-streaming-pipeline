"""Kiểm tra Data Readiness (Kafka offset vs Spark HDFS checkpoint) và cổng đối soát 3 chiều.

Phục vụ 2 nguyên tắc Seminar 2 trong DAG `report_snapshot_daily`:
- Nguyên tắc 5 (Data Readiness): kiểm tra Spark đã commit hết các offset hiện có trên Kafka,
  ghi manifest trạng thái tại `/credit_card/reports/readiness/` cho Airflow `PythonSensor`.
- Nguyên tắc 6 (Reconciliation Gate & Audit Log): đối soát 3 chiều (Count, Sum USD/VND, và
  tập `event_id` 2 chiều kiểu left_anti) giữa Kafka, 3 nhánh HDFS và staging snapshot.
  Nếu có bất kỳ sai lệch nào → ghi audit log `BLOCKED` và ném lỗi chặn bước `publish`.
"""

from __future__ import annotations

import csv
import io
import json
import logging
import uuid
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.parse import quote
from zoneinfo import ZoneInfo

from hdfs import InsecureClient

from common.alerts import notify_reconciliation_blocked
from common.config import Settings, settings
from export.snapshot import _parse_timestamp, _staging_dir

logger = logging.getLogger("export.readiness")


class ReconciliationGateError(RuntimeError):
    """Ném ra khi cổng đối soát phát hiện sai lệch để chặn công bố báo cáo."""


@dataclass(frozen=True)
class ReadinessReport:
    date: str
    checked_at: str
    run_id: str | None
    topic: str
    committed_batch_id: int | None
    expected: int
    processed: int
    total_lag: int
    lag_by_partition: dict[str, int]
    has_accepted_files: bool
    status: str  # "READY" | "WAITING"
    reason: str


@dataclass(frozen=True)
class KafkaRunSnapshot:
    topic: str
    deliveries: int
    event_ids: set[str]
    missing_event_id_count: int
    valid_amount_usd_by_id: dict[str, Decimal]

    @property
    def total_valid_amount_usd(self) -> Decimal:
        return sum(self.valid_amount_usd_by_id.values(), Decimal("0.00"))


@dataclass(frozen=True)
class _HdfsBranchDetail:
    branch: str
    hdfs_path: str
    part_files: int
    total_rows: int
    event_ids: set[str]
    duplicate_rows: int
    missing_event_id_rows: int
    valid_amount_usd_by_id: dict[str, Decimal]
    cutoff_event_ids: set[str]
    cutoff_amount_vnd: int

    @property
    def total_valid_amount_usd(self) -> Decimal:
        return sum(self.valid_amount_usd_by_id.values(), Decimal("0.00"))


def _hdfs_client(cfg: Settings = settings) -> InsecureClient:
    return InsecureClient(cfg.webhdfs_url, user=cfg.hdfs_user)


def _is_ignored_entry(name: str) -> bool:
    return name.startswith(("_", ".")) or name.endswith(".staging")


def _parse_decimal(raw: str | None) -> Decimal | None:
    if raw is None:
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    try:
        val = Decimal(cleaned)
    except InvalidOperation:
        return None
    return val if val.is_finite() else None


def _parse_int_vnd(raw: str | None) -> int:
    val = _parse_decimal(raw)
    if val is None or val != val.to_integral_value():
        raise ValueError(f"amount_vnd không phải số nguyên hợp lệ: {raw!r}")
    return int(val)


def _list_numeric_entries(client: Any, directory: str) -> set[int]:
    if client.status(directory, strict=False) is None:
        return set()
    result: set[int] = set()
    for name, meta in client.list(directory, status=True):
        if meta.get("type") == "FILE" and name.isdecimal():
            result.add(int(name))
    return result


def read_spark_committed_offsets(
    hdfs_client: Any,
    *,
    checkpoint_dir: str | None = None,
    topic: str | None = None,
    cfg: Settings = settings,
) -> tuple[int | None, dict[int, int]]:
    """Đọc offset Kafka của batch mới nhất đã commit trong checkpoint Spark trên HDFS."""
    cp = checkpoint_dir or cfg.hdfs_path("checkpoints", "transactions_v1")
    target_topic = topic or cfg.kafka_topic

    commits = _list_numeric_entries(hdfs_client, f"{cp}/commits")
    offsets = _list_numeric_entries(hdfs_client, f"{cp}/offsets")
    committed_both = commits & offsets
    if not committed_both:
        return None, {}

    latest_batch = max(committed_both)
    offset_file = f"{cp}/offsets/{latest_batch}"
    with hdfs_client.read(offset_file, encoding="utf-8") as reader:
        content = reader.read()

    # Spark offset log: dòng 1 = "v1", dòng 2 = metadata JSON, dòng 3+ = map topic -> {part: off}
    for raw_line in reversed(content.splitlines()):
        line = raw_line.strip()
        if not line.startswith("{"):
            continue
        try:
            payload = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict) and target_topic in payload:
            part_map = payload[target_topic]
            if isinstance(part_map, dict):
                return latest_batch, {int(k): int(v) for k, v in part_map.items()}

    return latest_batch, {}


def read_kafka_high_watermarks(
    cfg: Settings = settings,
    *,
    consumer_factory: Any | None = None,
) -> dict[int, int]:
    """Đọc high-watermark hiện tại của mọi partition trên topic Kafka."""
    if consumer_factory is None:
        from confluent_kafka import Consumer

        factory = Consumer
    else:
        factory = consumer_factory

    from confluent_kafka import TopicPartition

    consumer = factory(
        {
            "bootstrap.servers": cfg.kafka_bootstrap,
            "group.id": f"readiness-{uuid.uuid4().hex[:10]}",
            "enable.auto.commit": False,
        }
    )
    try:
        metadata = consumer.list_topics(cfg.kafka_topic, timeout=10.0)
        topic_meta = metadata.topics.get(cfg.kafka_topic)
        if topic_meta is None or topic_meta.error is not None:
            raise RuntimeError(f"Không đọc được metadata topic {cfg.kafka_topic}")

        watermarks: dict[int, int] = {}
        for part_id in sorted(topic_meta.partitions.keys()):
            _, high = consumer.get_watermark_offsets(
                TopicPartition(cfg.kafka_topic, part_id), timeout=10.0
            )
            watermarks[int(part_id)] = max(0, int(high))
        return watermarks
    finally:
        consumer.close()


def _list_committed_csv_files(client: Any, root_path: str) -> list[str]:
    if client.status(root_path, strict=False) is None:
        return []
    csv_files: list[str] = []
    stack = [root_path]
    while stack:
        current = stack.pop()
        for name, meta in sorted(client.list(current, status=True), key=lambda pair: pair[0]):
            if _is_ignored_entry(name):
                continue
            full_path = f"{current.rstrip('/')}/{name}"
            if meta.get("type") == "DIRECTORY":
                stack.append(full_path)
            elif meta.get("type") == "FILE" and name.endswith(".csv"):
                csv_files.append(full_path)
    return sorted(csv_files)


def _has_committed_accepted_files(
    client: Any, run_id: str | None, cfg: Settings = settings
) -> bool:
    accepted_dir = cfg.hdfs_path("processed", "accepted")
    if run_id is not None:
        target = f"{accepted_dir}/run_id={quote(run_id, safe='')}"
    else:
        target = accepted_dir
    return len(_list_committed_csv_files(client, target)) > 0


def check_data_readiness(
    run_id: str | None = None,
    *,
    cfg: Settings = settings,
    hdfs_client: Any | None = None,
    kafka_watermarks_fn: Callable[[], dict[int, int]] | None = None,
    now_fn: Callable[[ZoneInfo], datetime] = datetime.now,
    write_manifest: bool = True,
) -> ReadinessReport:
    """Kiểm tra Spark đã xử lý kịp Kafka offset chưa và ghi Readiness Manifest lên HDFS."""
    client = hdfs_client or _hdfs_client(cfg)
    now = now_fn(ZoneInfo(cfg.timezone))
    today = now.date().isoformat()
    checked_at = now.isoformat(timespec="seconds")

    kafka_offsets = (
        kafka_watermarks_fn()
        if kafka_watermarks_fn is not None
        else read_kafka_high_watermarks(cfg)
    )
    committed_batch_id, spark_offsets = read_spark_committed_offsets(client, cfg=cfg)

    all_parts = sorted(set(kafka_offsets) | set(spark_offsets))
    lag_by_part: dict[str, int] = {}
    total_expected = 0
    total_processed = 0
    total_lag = 0
    for p in all_parts:
        k_off = max(0, int(kafka_offsets.get(p, 0)))
        s_off = max(0, int(spark_offsets.get(p, 0)))
        lag = max(0, k_off - s_off)
        lag_by_part[str(p)] = lag
        total_expected += k_off
        total_processed += min(k_off, s_off)
        total_lag += lag

    has_accepted = _has_committed_accepted_files(client, run_id, cfg)

    if committed_batch_id is None:
        status = "WAITING"
        reason = "Spark chưa commit batch nào vào checkpoint HDFS."
    elif total_lag > 0:
        status = "WAITING"
        reason = (
            f"Spark còn trễ {total_lag} bản ghi so với Kafka "
            f"(expected={total_expected}, processed={total_processed})."
        )
    elif not has_accepted:
        status = "WAITING"
        scope = f"run_id={run_id}" if run_id else "processed/accepted"
        reason = f"Kafka lag=0 nhưng chưa có part-file accepted đã commit cho {scope}."
    else:
        status = "READY"
        reason = (
            f"Đủ dữ liệu: Kafka lag=0, Spark đã commit tới batch_id={committed_batch_id} "
            f"(expected={total_expected}, processed={total_processed})."
        )

    report = ReadinessReport(
        date=today,
        checked_at=checked_at,
        run_id=run_id,
        topic=cfg.kafka_topic,
        committed_batch_id=committed_batch_id,
        expected=total_expected,
        processed=total_processed,
        total_lag=total_lag,
        lag_by_partition=lag_by_part,
        has_accepted_files=has_accepted,
        status=status,
        reason=reason,
    )

    if write_manifest:
        payload = json.dumps(asdict(report), ensure_ascii=False, indent=2).encode("utf-8")
        readiness_dir = cfg.hdfs_path("reports", "readiness")
        client.write(f"{readiness_dir}/latest.json", data=payload, overwrite=True)
        client.write(f"{readiness_dir}/date={today}.json", data=payload, overwrite=True)

    return report


def is_data_ready(
    run_id: str | None = None,
    *,
    skip: bool = False,
    cfg: Settings = settings,
    hdfs_client: Any | None = None,
    kafka_watermarks_fn: Callable[[], dict[int, int]] | None = None,
) -> bool:
    """Hàm boolean dùng trực tiếp trong Airflow `PythonSensor`."""
    if skip:
        logger.info("Bỏ qua kiểm tra Data Readiness Sensor theo cấu hình trigger.")
        return True
    report = check_data_readiness(
        run_id=run_id,
        cfg=cfg,
        hdfs_client=hdfs_client,
        kafka_watermarks_fn=kafka_watermarks_fn,
    )
    if report.status == "READY":
        logger.info("[Data Readiness] READY: %s", report.reason)
        return True
    logger.info("[Data Readiness] WAITING: %s", report.reason)
    return False


def scan_kafka_run_with_amounts(
    run_id: str,
    cfg: Settings = settings,
    *,
    consumer_factory: Any | None = None,
) -> KafkaRunSnapshot:
    """Quét topic Kafka theo run_id: thu tập event_id và tổng amount_usd hợp lệ."""
    if consumer_factory is None:
        from confluent_kafka import Consumer

        factory = Consumer
    else:
        factory = consumer_factory

    from confluent_kafka import TopicPartition

    consumer = factory(
        {
            "bootstrap.servers": cfg.kafka_bootstrap,
            "group.id": f"reconcile-gate-{uuid.uuid4().hex[:10]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    deliveries = 0
    missing_event_id = 0
    event_ids: set[str] = set()
    valid_usd_by_id: dict[str, Decimal] = {}

    try:
        metadata = consumer.list_topics(cfg.kafka_topic, timeout=10.0)
        topic_meta = metadata.topics.get(cfg.kafka_topic)
        if topic_meta is None or topic_meta.error is not None:
            raise RuntimeError(f"Không đọc được metadata topic {cfg.kafka_topic}")

        for part_id in sorted(topic_meta.partitions.keys()):
            tp = TopicPartition(cfg.kafka_topic, part_id)
            low, high = consumer.get_watermark_offsets(tp, timeout=10.0)
            if low >= high:
                continue

            consumer.assign([TopicPartition(cfg.kafka_topic, part_id, low)])
            target_last_offset = high - 1
            empty_polls = 0
            while True:
                msg = consumer.poll(1.0)
                if msg is None:
                    empty_polls += 1
                    if empty_polls >= 5:
                        break
                    continue
                if msg.error():
                    continue
                empty_polls = 0

                raw_val = msg.value()
                if raw_val:
                    try:
                        parsed = json.loads(raw_val.decode("utf-8"))
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        parsed = None
                    if isinstance(parsed, dict) and parsed.get("run_id") == run_id:
                        deliveries += 1
                        ev_id = parsed.get("event_id")
                        if isinstance(ev_id, str) and ev_id.strip():
                            clean_id = ev_id.strip()
                            event_ids.add(clean_id)
                            if clean_id not in valid_usd_by_id:
                                amt = _parse_decimal(str(parsed.get("amount_usd", "")))
                                if amt is not None:
                                    valid_usd_by_id[clean_id] = amt
                        else:
                            missing_event_id += 1

                if msg.offset() >= target_last_offset:
                    break
    finally:
        consumer.close()

    return KafkaRunSnapshot(
        topic=cfg.kafka_topic,
        deliveries=deliveries,
        event_ids=event_ids,
        missing_event_id_count=missing_event_id,
        valid_amount_usd_by_id=valid_usd_by_id,
    )


def _scan_hdfs_branch_detailed(
    client: Any,
    *,
    branch: str,
    base_parts: tuple[str, ...],
    run_id: str,
    cutoff: datetime | None,
    cfg: Settings = settings,
) -> _HdfsBranchDetail:
    run_dir = cfg.hdfs_path(*base_parts, f"run_id={quote(run_id, safe='')}")
    files = _list_committed_csv_files(client, run_dir)

    total_rows = 0
    missing_event_id = 0
    event_ids: set[str] = set()
    valid_usd_by_id: dict[str, Decimal] = {}
    cutoff_kept: dict[str, tuple[datetime, int]] = {}

    for path in files:
        with client.read(path, encoding="utf-8") as reader:
            text = reader.read()
        for row in csv.DictReader(io.StringIO(text)):
            total_rows += 1
            ev_id = (row.get("event_id") or "").strip()
            if not ev_id:
                missing_event_id += 1
                continue
            event_ids.add(ev_id)
            if ev_id not in valid_usd_by_id:
                amt = _parse_decimal(row.get("amount_usd"))
                if amt is not None:
                    valid_usd_by_id[ev_id] = amt

            if branch == "accepted" and cutoff is not None:
                processed_at = _parse_timestamp(row["processed_at"], "processed_at")
                if processed_at <= cutoff:
                    amt_vnd = _parse_int_vnd(row.get("amount_vnd"))
                    if ev_id not in cutoff_kept or processed_at < cutoff_kept[ev_id][0]:
                        cutoff_kept[ev_id] = (processed_at, amt_vnd)

    dup_rows = max(0, total_rows - len(event_ids) - missing_event_id)
    return _HdfsBranchDetail(
        branch=branch,
        hdfs_path=run_dir,
        part_files=len(files),
        total_rows=total_rows,
        event_ids=event_ids,
        duplicate_rows=dup_rows,
        missing_event_id_rows=missing_event_id,
        valid_amount_usd_by_id=valid_usd_by_id,
        cutoff_event_ids=set(cutoff_kept.keys()),
        cutoff_amount_vnd=sum(vnd for _, vnd in cutoff_kept.values()),
    )


def verify_reconciliation_gate(
    run_id: str,
    snapshot_id: str,
    *,
    skip: bool = False,
    cfg: Settings = settings,
    hdfs_client: Any | None = None,
    kafka_scanner: Callable[[str], KafkaRunSnapshot] | None = None,
    now_fn: Callable[[ZoneInfo], datetime] = datetime.now,
    write_audit: bool = True,
) -> dict[str, Any]:
    """Cổng đối soát 3 chiều (Count + Sum USD/VND + 2-way ID) trước bước `publish`.

    Ghi audit log lên `/credit_card/audit/reconciliation/snapshot_id=<snapshot_id>.json`.
    Nếu bất kỳ bất biến nào FAIL → ném `ReconciliationGateError` để CHẶN công bố báo cáo.
    """
    if skip:
        logger.info(
            "Bỏ qua Reconciliation Gate cho snapshot_id=%s theo cấu hình trigger.",
            snapshot_id,
        )
        return {"snapshot_id": snapshot_id, "run_id": run_id, "status": "SKIPPED"}

    client = hdfs_client or _hdfs_client(cfg)
    checked_at = now_fn(ZoneInfo(cfg.timezone)).isoformat(timespec="seconds")

    _staging_dir(snapshot_id)  # kiểm tra đúng định dạng YYYYMMDD_HHmmss
    staging_manifest_path = cfg.hdfs_path(
        "reports", "staging", f"snapshot_id={snapshot_id}", "manifest.json"
    )
    if client.status(staging_manifest_path, strict=False) is None:
        raise FileNotFoundError(f"Không tìm thấy staging manifest: {staging_manifest_path}")
    with client.read(staging_manifest_path, encoding="utf-8") as reader:
        staging_manifest = json.loads(reader.read())

    cutoff = _parse_timestamp(staging_manifest["snapshot_cutoff"], "snapshot_cutoff")
    scan_kafka = kafka_scanner or (lambda r: scan_kafka_run_with_amounts(r, cfg))
    kafka_snap = scan_kafka(run_id)

    acc = _scan_hdfs_branch_detailed(
        client, branch="accepted", base_parts=("processed", "accepted"),
        run_id=run_id, cutoff=cutoff, cfg=cfg,
    )
    fraud = _scan_hdfs_branch_detailed(
        client, branch="fraud", base_parts=("audit", "fraud"),
        run_id=run_id, cutoff=None, cfg=cfg,
    )
    rej = _scan_hdfs_branch_detailed(
        client, branch="rejected", base_parts=("audit", "rejected"),
        run_id=run_id, cutoff=None, cfg=cfg,
    )

    overlaps = (
        (acc.event_ids & fraud.event_ids)
        | (acc.event_ids & rej.event_ids)
        | (fraud.event_ids & rej.event_ids)
    )
    hdfs_union = acc.event_ids | fraud.event_ids | rej.event_ids
    missing_in_hdfs = sorted(kafka_snap.event_ids - hdfs_union)
    extra_in_hdfs = sorted(hdfs_union - kafka_snap.event_ids)

    kafka_sum_usd = kafka_snap.total_valid_amount_usd
    hdfs_sum_usd = (
        acc.total_valid_amount_usd
        + fraud.total_valid_amount_usd
        + rej.total_valid_amount_usd
    )

    staging_row_count = int(staging_manifest["row_count"])
    staging_total_vnd = int(staging_manifest["total_amount_vnd"])

    invariants = {
        "unique_event_id_per_branch": (
            acc.duplicate_rows == 0
            and fraud.duplicate_rows == 0
            and rej.duplicate_rows == 0
        ),
        "single_final_status_per_event": len(overlaps) == 0,
        "count_matches_source_to_target": (
            len(kafka_snap.event_ids) > 0
            and len(kafka_snap.event_ids)
            == len(acc.event_ids) + len(fraud.event_ids) + len(rej.event_ids)
        ),
        "two_way_id_match_kafka_hdfs": (
            len(kafka_snap.event_ids) > 0
            and len(missing_in_hdfs) == 0
            and len(extra_in_hdfs) == 0
        ),
        "sum_usd_matches_source_to_target": kafka_sum_usd == hdfs_sum_usd,
        "staging_snapshot_matches_accepted": (
            staging_row_count == len(acc.cutoff_event_ids)
            and staging_total_vnd == acc.cutoff_amount_vnd
        ),
    }
    all_passed = all(invariants.values())

    audit_record: dict[str, Any] = {
        "snapshot_id": snapshot_id,
        "run_id": run_id,
        "checked_at": checked_at,
        "status": "PASS" if all_passed else "BLOCKED",
        "counts": {
            "kafka_unique": len(kafka_snap.event_ids),
            "hdfs_accepted": len(acc.event_ids),
            "hdfs_fraud": len(fraud.event_ids),
            "hdfs_rejected": len(rej.event_ids),
            "hdfs_total_unique": len(hdfs_union),
            "cross_branch_overlaps": len(overlaps),
            "missing_in_hdfs": len(missing_in_hdfs),
            "extra_in_hdfs": len(extra_in_hdfs),
            "staging_row_count": staging_row_count,
            "accepted_up_to_cutoff": len(acc.cutoff_event_ids),
        },
        "sums": {
            "kafka_valid_amount_usd": format(kafka_sum_usd, "f"),
            "hdfs_valid_amount_usd": format(hdfs_sum_usd, "f"),
            "staging_total_amount_vnd": str(staging_total_vnd),
            "accepted_cutoff_amount_vnd": str(acc.cutoff_amount_vnd),
        },
        "missing_in_hdfs_sample": missing_in_hdfs[:10],
        "extra_in_hdfs_sample": extra_in_hdfs[:10],
        "invariants": invariants,
    }

    if write_audit:
        audit_path = cfg.hdfs_path("audit", "reconciliation", f"snapshot_id={snapshot_id}.json")
        client.write(
            audit_path,
            data=json.dumps(audit_record, ensure_ascii=False, indent=2).encode("utf-8"),
            overwrite=True,
        )

    if not all_passed:
        failed = [name for name, ok in invariants.items() if not ok]
        notify_reconciliation_blocked(audit_record, failed_invariants=failed, cfg=cfg)
        raise ReconciliationGateError(
            f"CHẶN CÔNG BỐ snapshot_id={snapshot_id} (run_id={run_id}): "
            f"bất biến không khớp {failed} "
            f"(missing_in_hdfs={len(missing_in_hdfs)}, extra_in_hdfs={len(extra_in_hdfs)}, "
            f"kafka_usd={kafka_sum_usd}, hdfs_usd={hdfs_sum_usd})"
        )

    logger.info(
        "[Reconciliation Gate] PASS snapshot_id=%s run_id=%s: "
        "kafka=%d == accepted(%d)+fraud(%d)+rejected(%d), usd=%s, vnd=%d",
        snapshot_id,
        run_id,
        len(kafka_snap.event_ids),
        len(acc.event_ids),
        len(fraud.event_ids),
        len(rej.event_ids),
        kafka_sum_usd,
        staging_total_vnd,
    )
    return audit_record
