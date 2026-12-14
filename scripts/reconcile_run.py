"""Script đối soát số liệu theo run_id: Producer log <-> Kafka <-> HDFS (Task B9 / A7).

    docker compose run --rm tools python scripts/reconcile_run.py <run_id>
    docker compose run --rm tools python scripts/reconcile_run.py <run_id> --markdown
    docker compose run --rm tools python scripts/reconcile_run.py <run_id> --json
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import sys
import uuid
from collections import Counter
from dataclasses import asdict, dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from urllib.parse import quote

from confluent_kafka import Consumer, TopicPartition
from hdfs import InsecureClient

from common.config import Settings, settings


@dataclass(frozen=True)
class ProducerLogSummary:
    found: bool
    log_path: str
    source_file_id: str | None = None
    csv_path: str | None = None
    rows_read: int = 0
    events_sent: int = 0
    rows_skipped: int = 0
    delivery_errors: int = 0
    interrupted: bool = False
    skipped_rows_sample: list[dict[str, Any]] | None = None


@dataclass(frozen=True)
class KafkaSummary:
    topic: str
    deliveries: int
    unique_event_ids: int
    duplicate_deliveries: int
    missing_event_id_count: int


@dataclass(frozen=True)
class HdfsBranchSummary:
    branch: str
    hdfs_path: str
    part_files: int
    total_rows: int
    unique_event_ids: int
    duplicate_rows: int
    missing_event_id_rows: int
    total_amount_usd: str | None = None
    total_amount_vnd: str | None = None
    reason_breakdown: dict[str, int] | None = None


@dataclass(frozen=True)
class ReconciliationReport:
    run_id: str
    producer_log: ProducerLogSummary
    kafka: KafkaSummary
    hdfs_accepted: HdfsBranchSummary
    hdfs_fraud: HdfsBranchSummary
    hdfs_rejected: HdfsBranchSummary
    hdfs_total_unique_events: int
    cross_branch_overlaps: int
    missing_in_hdfs_count: int
    extra_in_hdfs_count: int
    missing_in_hdfs_sample: list[str]
    extra_in_hdfs_sample: list[str]
    invariants: dict[str, bool]
    all_passed: bool


def read_producer_log(run_id: str, log_dir: Path) -> ProducerLogSummary:
    """Đọc file nhật ký logs/producer_<run_id>.jsonl do Producer (B5) tạo ra."""
    log_path = log_dir / f"producer_{run_id}.jsonl"
    if not log_path.is_file():
        return ProducerLogSummary(found=False, log_path=log_path.as_posix())

    source_file_id: str | None = None
    csv_path: str | None = None
    summary_entry: dict[str, Any] | None = None
    skipped_rows: list[dict[str, Any]] = []
    delivery_err_count = 0

    with log_path.open(mode="r", encoding="utf-8") as handle:
        for raw_line in handle:
            line = raw_line.strip()
            if not line:
                continue
            entry = json.loads(line)
            if not isinstance(entry, dict):
                continue
            kind = entry.get("type")
            if kind == "run_start":
                source_file_id = entry.get("source_file_id")
                csv_path = entry.get("csv_path")
            elif kind == "skipped_row":
                skipped_rows.append(
                    {
                        "row": entry.get("source_row_number"),
                        "reason": entry.get("reason"),
                    }
                )
            elif kind == "delivery_error":
                delivery_err_count += 1
            elif kind == "run_summary":
                summary_entry = entry

    if summary_entry is not None:
        return ProducerLogSummary(
            found=True,
            log_path=log_path.as_posix(),
            source_file_id=summary_entry.get("source_file_id") or source_file_id,
            csv_path=csv_path,
            rows_read=int(summary_entry.get("rows_read", 0)),
            events_sent=int(summary_entry.get("events_sent", 0)),
            rows_skipped=int(summary_entry.get("rows_skipped", len(skipped_rows))),
            delivery_errors=int(summary_entry.get("delivery_errors", delivery_err_count)),
            interrupted=bool(summary_entry.get("interrupted", False)),
            skipped_rows_sample=skipped_rows[:10],
        )

    return ProducerLogSummary(
        found=True,
        log_path=log_path.as_posix(),
        source_file_id=source_file_id,
        csv_path=csv_path,
        rows_read=len(skipped_rows),
        events_sent=0,
        rows_skipped=len(skipped_rows),
        delivery_errors=delivery_err_count,
        interrupted=True,
        skipped_rows_sample=skipped_rows[:10],
    )


def scan_kafka_run(
    run_id: str,
    cfg: Settings = settings,
    *,
    consumer_factory: Any = Consumer,
) -> tuple[KafkaSummary, set[str]]:
    """Quét toàn bộ partition của topic Kafka để đếm delivery và event_id duy nhất theo run_id."""
    consumer = consumer_factory(
        {
            "bootstrap.servers": cfg.kafka_bootstrap,
            "group.id": f"reconcile-{uuid.uuid4().hex[:10]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    deliveries = 0
    missing_event_id = 0
    event_ids: set[str] = set()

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
                            event_ids.add(ev_id.strip())
                        else:
                            missing_event_id += 1

                if msg.offset() >= target_last_offset:
                    break
    finally:
        consumer.close()

    summary = KafkaSummary(
        topic=cfg.kafka_topic,
        deliveries=deliveries,
        unique_event_ids=len(event_ids),
        duplicate_deliveries=max(0, deliveries - len(event_ids) - missing_event_id),
        missing_event_id_count=missing_event_id,
    )
    return summary, event_ids


def _is_ignored_entry(name: str) -> bool:
    """Bỏ qua thư mục/file ẩn (_, .) và thư mục staging của Spark A5 (.staging)."""
    return name.startswith(("_", ".")) or name.endswith(".staging")


def _list_committed_csv_files(client: Any, root_path: str) -> list[str]:
    """Liệt kê đệ quy toàn bộ part-file CSV đã công bố dưới một thư mục HDFS."""
    if client.status(root_path, strict=False) is None:
        return []

    csv_files: list[str] = []
    stack = [root_path]
    while stack:
        current = stack.pop()
        entries = sorted(client.list(current, status=True), key=lambda pair: pair[0])
        for name, meta in entries:
            if _is_ignored_entry(name):
                continue
            full_path = f"{current.rstrip('/')}/{name}"
            if meta.get("type") == "DIRECTORY":
                stack.append(full_path)
            elif meta.get("type") == "FILE" and name.endswith(".csv"):
                csv_files.append(full_path)
    return sorted(csv_files)


def scan_hdfs_branch(
    client: Any,
    *,
    branch: str,
    base_parts: tuple[str, ...],
    run_id: str,
    cfg: Settings = settings,
) -> tuple[HdfsBranchSummary, set[str]]:
    """Đọc các part-file CSV của 1 nhánh (accepted / fraud / rejected) trên HDFS theo run_id."""
    encoded_run = quote(run_id, safe="")
    run_dir = cfg.hdfs_path(*base_parts, f"run_id={encoded_run}")
    files = _list_committed_csv_files(client, run_dir)

    total_rows = 0
    missing_event_id_rows = 0
    event_ids: set[str] = set()
    sum_usd = Decimal("0.00")
    sum_vnd = Decimal("0")
    reason_counts: Counter[str] = Counter()

    for file_path in files:
        with client.read(file_path, encoding="utf-8") as reader:
            text = reader.read()
        csv_reader = csv.DictReader(io.StringIO(text))
        for row in csv_reader:
            total_rows += 1
            ev_id = (row.get("event_id") or "").strip()
            if ev_id:
                event_ids.add(ev_id)
            else:
                missing_event_id_rows += 1

            if branch == "accepted":
                try:
                    sum_usd += Decimal((row.get("amount_usd") or "0").strip())
                    sum_vnd += Decimal((row.get("amount_vnd") or "0").strip())
                except InvalidOperation:
                    pass
            elif branch == "rejected":
                code = (row.get("reason_code") or "UNKNOWN").strip()
                reason_counts[code] += 1

    duplicate_rows = max(0, total_rows - len(event_ids) - missing_event_id_rows)
    summary = HdfsBranchSummary(
        branch=branch,
        hdfs_path=run_dir,
        part_files=len(files),
        total_rows=total_rows,
        unique_event_ids=len(event_ids),
        duplicate_rows=duplicate_rows,
        missing_event_id_rows=missing_event_id_rows,
        total_amount_usd=str(sum_usd) if branch == "accepted" else None,
        total_amount_vnd=str(sum_vnd) if branch == "accepted" else None,
        reason_breakdown=dict(reason_counts.most_common()) if branch == "rejected" else None,
    )
    return summary, event_ids


def reconcile_run(
    run_id: str,
    *,
    cfg: Settings = settings,
    log_dir: Path | None = None,
    hdfs_client: Any | None = None,
    kafka_scanner: Any | None = None,
) -> ReconciliationReport:
    """Tổng hợp đối soát cho 1 run_id trên Producer log, Kafka và 3 nhánh HDFS."""
    actual_log_dir = log_dir if log_dir is not None else Path(os.getenv("PRODUCER_LOG_DIR", "logs"))
    producer_log = read_producer_log(run_id, actual_log_dir)

    scan_kafka = kafka_scanner or (lambda r: scan_kafka_run(r, cfg))
    kafka_summary, kafka_ids = scan_kafka(run_id)

    client = hdfs_client or InsecureClient(cfg.webhdfs_url, user=cfg.hdfs_user)
    acc_summary, acc_ids = scan_hdfs_branch(
        client, branch="accepted", base_parts=("processed", "accepted"), run_id=run_id, cfg=cfg
    )
    fraud_summary, fraud_ids = scan_hdfs_branch(
        client, branch="fraud", base_parts=("audit", "fraud"), run_id=run_id, cfg=cfg
    )
    rej_summary, rej_ids = scan_hdfs_branch(
        client, branch="rejected", base_parts=("audit", "rejected"), run_id=run_id, cfg=cfg
    )

    overlaps = (acc_ids & fraud_ids) | (acc_ids & rej_ids) | (fraud_ids & rej_ids)
    hdfs_union = acc_ids | fraud_ids | rej_ids
    missing_in_hdfs = sorted(kafka_ids - hdfs_union)
    extra_in_hdfs = sorted(hdfs_union - kafka_ids)

    inv_unique_in_branch = (
        acc_summary.duplicate_rows == 0
        and fraud_summary.duplicate_rows == 0
        and rej_summary.duplicate_rows == 0
    )
    inv_disjoint_status = len(overlaps) == 0
    inv_kafka_equals_hdfs = (
        len(kafka_ids) == len(acc_ids) + len(fraud_ids) + len(rej_ids)
        and len(missing_in_hdfs) == 0
        and len(extra_in_hdfs) == 0
    )

    invariants: dict[str, bool] = {
        "unique_event_id_per_branch": inv_unique_in_branch,
        "single_final_status_per_event": inv_disjoint_status,
        "kafka_logical_equals_hdfs_total": inv_kafka_equals_hdfs,
    }
    if producer_log.found:
        inv_csv_equals_sent_plus_skipped = (
            producer_log.rows_read == producer_log.events_sent + producer_log.rows_skipped
        )
        inv_producer_equals_kafka = producer_log.events_sent == kafka_summary.unique_event_ids
        invariants["csv_read_equals_sent_plus_skipped"] = inv_csv_equals_sent_plus_skipped
        invariants["producer_sent_equals_kafka_logical"] = inv_producer_equals_kafka

    return ReconciliationReport(
        run_id=run_id,
        producer_log=producer_log,
        kafka=kafka_summary,
        hdfs_accepted=acc_summary,
        hdfs_fraud=fraud_summary,
        hdfs_rejected=rej_summary,
        hdfs_total_unique_events=len(hdfs_union),
        cross_branch_overlaps=len(overlaps),
        missing_in_hdfs_count=len(missing_in_hdfs),
        extra_in_hdfs_count=len(extra_in_hdfs),
        missing_in_hdfs_sample=missing_in_hdfs[:10],
        extra_in_hdfs_sample=extra_in_hdfs[:10],
        invariants=invariants,
        all_passed=all(invariants.values()),
    )


def format_markdown_table(r: ReconciliationReport) -> str:
    """Xuất bảng Markdown để A dán trực tiếp vào báo cáo đối soát A7."""
    log = r.producer_log
    log_read = f"{log.rows_read:,}" if log.found else "*(không có file log)*"
    log_skip = f"{log.rows_skipped:,}" if log.found else "–"
    log_sent = f"{log.events_sent:,}" if log.found else "–"

    lines = [
        f"### Bảng đối soát phiên `{r.run_id}`",
        "",
        "| Chặng dữ liệu | Số dòng / delivery | Số `event_id` duy nhất | Ghi chú |",
        "|---|---:|---:|---|",
        f"| CSV đã đọc (log producer) | {log_read} | – | "
        f"file `{log.log_path}` (lỗi bỏ qua: {log_skip}, gửi: {log_sent}) |",
        f"| Kafka (`{r.kafka.topic}`) | {r.kafka.deliveries:,} | {r.kafka.unique_event_ids:,} | "
        f"delivery trùng: {r.kafka.duplicate_deliveries:,} |",
        f"| HDFS `accepted` | {r.hdfs_accepted.total_rows:,} | "
        f"{r.hdfs_accepted.unique_event_ids:,} | "
        f"{r.hdfs_accepted.part_files} part-file; "
        f"USD={r.hdfs_accepted.total_amount_usd}; VND={r.hdfs_accepted.total_amount_vnd} |",
        f"| HDFS `fraud` | {r.hdfs_fraud.total_rows:,} | {r.hdfs_fraud.unique_event_ids:,} | "
        f"{r.hdfs_fraud.part_files} part-file |",
        f"| HDFS `rejected` | {r.hdfs_rejected.total_rows:,} | "
        f"{r.hdfs_rejected.unique_event_ids:,} | "
        f"{r.hdfs_rejected.part_files} part-file; {r.hdfs_rejected.reason_breakdown or {}} |",
        f"| **Tổng HDFS (hợp 3 nhánh)** | – | **{r.hdfs_total_unique_events:,}** | "
        f"trùng giữa các nhánh: {r.cross_branch_overlaps}; "
        f"thiếu so với Kafka: {r.missing_in_hdfs_count}; thừa: {r.extra_in_hdfs_count} |",
        "",
        "**Kiểm tra bất biến (DATA_CONTRACT mục 5):**",
    ]
    for name, passed in r.invariants.items():
        mark = "PASS" if passed else "FAIL"
        lines.append(f"- `{name}`: **{mark}**")
    lines.append(f"\n**Kết luận:** {'KHỚP TOÀN BỘ (PASS)' if r.all_passed else 'CÓ CHÊNH LỆCH'}")
    return "\n".join(lines)


def _print_text_report(r: ReconciliationReport) -> None:
    print(f"=== ĐỐI SOÁT DỮ LIỆU THEO RUN_ID: {r.run_id} ===")
    print("\n[1] Producer Log")
    if r.producer_log.found:
        print(f"  File log         : {r.producer_log.log_path}")
        print(f"  CSV đã đọc       : {r.producer_log.rows_read:,}")
        print(f"  Dòng lỗi bỏ qua  : {r.producer_log.rows_skipped:,}")
        print(f"  Sự kiện đã gửi   : {r.producer_log.events_sent:,}")
        if r.producer_log.interrupted:
            print("  Trạng thái phiên : Dừng giữa chừng (Ctrl+C)")
    else:
        print(f"  Không tìm thấy file log: {r.producer_log.log_path}")

    print(f"\n[2] Kafka ({r.kafka.topic})")
    print(f"  Tổng delivery    : {r.kafka.deliveries:,}")
    print(f"  event_id duy nhất: {r.kafka.unique_event_ids:,}")
    print(f"  Delivery lặp     : {r.kafka.duplicate_deliveries:,}")

    print("\n[3] HDFS (3 nhánh Spark A5)")
    for b in (r.hdfs_accepted, r.hdfs_fraud, r.hdfs_rejected):
        extra = ""
        if b.branch == "accepted":
            extra = f" | USD={b.total_amount_usd} | VND={b.total_amount_vnd}"
        elif b.branch == "rejected" and b.reason_breakdown:
            extra = f" | reasons={b.reason_breakdown}"
        print(
            f"  {b.branch:<10}: rows={b.total_rows:,} | unique_event_id={b.unique_event_ids:,} "
            f"| dup={b.duplicate_rows} | files={b.part_files}{extra}"
        )
    print(
        f"  Tổng hợp 3 nhánh : unique_event_id={r.hdfs_total_unique_events:,} "
        f"| trùng chéo nhánh={r.cross_branch_overlaps} "
        f"| thiếu so với Kafka={r.missing_in_hdfs_count} "
        f"| thừa so với Kafka={r.extra_in_hdfs_count}"
    )

    print("\n[4] Kiểm tra bất biến (DATA_CONTRACT mục 5)")
    for name, passed in r.invariants.items():
        print(f"  {'PASS' if passed else 'FAIL'}  {name}")
    print(
        "\nKẾT LUẬN: KHỚP TOÀN BỘ (PASS)"
        if r.all_passed
        else "\nKẾT LUẬN: CÓ CHÊNH LỆCH — CẦN A KIỂM TRA (A7)"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Đối soát số dòng CSV, log producer, Kafka và HDFS theo run_id (Task B9)."
    )
    parser.add_argument(
        "run_id",
        help="Mã phiên chạy cần đối soát (ví dụ: run_20261207_090000_ab).",
    )
    parser.add_argument(
        "--log-dir",
        default=os.getenv("PRODUCER_LOG_DIR", "logs"),
        help="Thư mục chứa file producer_<run_id>.jsonl (mặc định: logs).",
    )
    parser.add_argument("--markdown", action="store_true", help="Xuất dạng bảng Markdown cho A7.")
    parser.add_argument("--json", action="store_true", help="Xuất dạng JSON.")
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Trả mã thoát 1 nếu có bất biến không khớp.",
    )
    args = parser.parse_args(argv)

    try:
        report = reconcile_run(args.run_id, log_dir=Path(args.log_dir))
    except Exception as exc:  # noqa: BLE001
        print(f"LỖI đối soát: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(asdict(report), ensure_ascii=False, indent=2))
    elif args.markdown:
        print(format_markdown_table(report))
    else:
        _print_text_report(report)

    if args.strict and not report.all_passed:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
