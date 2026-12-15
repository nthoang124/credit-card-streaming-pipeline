"""Kafka Producer đọc từng dòng CSV giao dịch và phát sự kiện JSON (Task B2, B5).

    docker compose run --rm tools python -m producer.main
    docker compose run --rm -e PRODUCER_MAX_ROWS=10 -e RUN_ID=run_01 tools python -m producer.main
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import os
import random
import re
import sys
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from confluent_kafka import KafkaError, KafkaException, Message, Producer

from common.config import Settings, settings
from common.schemas import EVENT_FIELDS, SCHEMA_VERSION, SOURCE_COLUMNS

logger = logging.getLogger("producer")

_PLAIN_DECIMAL_RE = re.compile(r"[+-]?(\d+(\.\d*)?|\.\d+)")
_SAFE_RUN_ID_RE = re.compile(r"[A-Za-z0-9._-]+")
DEFAULT_MAX_RETRIES = 3
MAX_BUFFER_POLLS = 10


@dataclass(frozen=True)
class ProducerStats:
    run_id: str
    source_file_id: str
    rows_read: int
    events_sent: int
    rows_skipped: int
    interrupted: bool = False
    log_file: str | None = None


def compute_source_file_id(csv_path: Path) -> str:
    """Dấu vân tay 16 ký tự hex từ nội dung file CSV nguồn."""
    return hashlib.sha256(csv_path.read_bytes()).hexdigest()[:16]


def make_event_id(run_id: str, source_file_id: str, source_row_number: int) -> str:
    """ID tất định 24 ký tự hex cho một dòng trong một phiên phát."""
    payload = f"{run_id}:{source_file_id}:{source_row_number}".encode()
    return hashlib.sha256(payload).hexdigest()[:24]


def generate_run_id(now: datetime) -> str:
    """Sinh run_id mới dạng run_YYYYMMDD_HHMMSS_<6hex>."""
    return f"run_{now:%Y%m%d_%H%M%S}_{uuid.uuid4().hex[:6]}"


def validate_run_id(run_id: str) -> str:
    """Kiểm tra run_id an toàn để dùng trong đường dẫn partition HDFS run_id=<id>."""
    cleaned = run_id.strip()
    if not cleaned or not _SAFE_RUN_ID_RE.fullmatch(cleaned):
        raise ValueError(
            f"RUN_ID không hợp lệ ({run_id!r}): chỉ dùng chữ cái, số và ký tự '.', '_', '-'."
        )
    return cleaned


def normalize_optional_str(raw: str) -> str | None:
    """Bỏ khoảng trắng hai đầu; chuỗi rỗng đổi thành None (null trong JSON)."""
    val = raw.strip()
    return val if val != "" else None


def normalize_date(year: str, month: str, day: str) -> str | None:
    """Ghép Year-Month-Day thành YYYY-MM-DD (đệm số 0, không kiểm tra lịch).

    Không chuẩn hóa được thì gửi nguyên văn '<Year>-<Month>-<Day>'.
    """
    y, m, d = year.strip(), month.strip(), day.strip()
    if y == "" and m == "" and d == "":
        return None
    if y.isdigit() and m.isdigit() and d.isdigit():
        return f"{int(y):04d}-{int(m):02d}-{int(d):02d}"
    return f"{y}-{m}-{d}"


def normalize_time(raw: str) -> str | None:
    """Đổi HH:mm thành HH:mm:ss; không chuẩn hóa được thì gửi nguyên văn."""
    val = raw.strip()
    if val == "":
        return None
    parts = val.split(":")
    if len(parts) == 2:
        h, m = parts
        if h.isdigit() and 1 <= len(h) <= 2 and m.isdigit() and len(m) == 2:
            return f"{int(h):02d}:{m}:00"
    elif len(parts) == 3:
        h, m, s = parts
        if (
            h.isdigit()
            and 1 <= len(h) <= 2
            and m.isdigit()
            and len(m) == 2
            and s.isdigit()
            and len(s) == 2
        ):
            return f"{int(h):02d}:{m}:{s}"
    return val


def normalize_amount(raw: str) -> str | None:
    """Bỏ '$' và dấu phẩy, giữ dấu âm, định dạng thập phân; lỗi thì gửi nguyên văn."""
    val = raw.strip()
    if val == "":
        return None
    cleaned = val.replace("$", "").replace(",", "").strip()
    # Chỉ nhận dạng thập phân thường; Decimal còn nhận '1e3', '1_000', 'NaN' nên phải chặn trước.
    if not _PLAIN_DECIMAL_RE.fullmatch(cleaned):
        return val
    try:
        dec = Decimal(cleaned)
    except InvalidOperation:  # pragma: no cover - regex đã lọc
        return val
    if dec == 0:
        return "0.00"
    exponent = dec.as_tuple().exponent
    if isinstance(exponent, int) and exponent >= -2:
        return f"{dec:.2f}"
    return format(dec, "f")


def normalize_zip(raw: str) -> str | None:
    """Chuỗi ZIP: bỏ đuôi '.0', ZIP toàn chữ số ngắn hơn 5 ký tự thì đệm số 0 đầu; rỗng thành None.

    CSV nguồn lưu ZIP dạng số nên mất số 0 đầu: NJ `08053` thành `8053.0`,
    MA `01536` thành `1536.0`.
    """
    val = raw.strip()
    if val == "":
        return None
    if val.endswith(".0") and len(val) > 2:
        val = val[:-2]
    if val.isdigit() and len(val) < 5:
        return val.zfill(5)
    return val


def normalize_is_fraud(raw: str) -> bool | None:
    """Yes -> True, No -> False, giá trị khác -> None (Spark gán INVALID_SCHEMA)."""
    val = raw.strip()
    if val == "Yes":
        return True
    if val == "No":
        return False
    return None


def make_message_key(user_id: str | None, card_id: str | None) -> str:
    """Key Kafka '<user_id>_<card_id>' để giữ thứ tự giao dịch trên cùng một thẻ."""
    return f"{user_id or ''}_{card_id or ''}"


def build_event(
    row: list[str],
    *,
    run_id: str,
    source_file_id: str,
    source_row_number: int,
    read_time: datetime,
) -> dict[str, Any]:
    """Chuyển 1 dòng CSV (đủ 15 cột) sang dict sự kiện đúng thứ tự EVENT_FIELDS."""
    (
        user,
        card,
        year,
        month,
        day,
        tx_time,
        amount,
        use_chip,
        merchant_name,
        merchant_city,
        merchant_state,
        zip_code,
        mcc,
        errors,
        is_fraud,
    ) = row

    event: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "event_id": make_event_id(run_id, source_file_id, source_row_number),
        "run_id": run_id,
        "source_file_id": source_file_id,
        "source_row_number": source_row_number,
        "read_at": read_time.isoformat(timespec="seconds"),
        "fx_date": read_time.date().isoformat(),
        "transaction_date": normalize_date(year, month, day),
        "transaction_time": normalize_time(tx_time),
        "user_id": normalize_optional_str(user),
        "card_id": normalize_optional_str(card),
        "amount_usd": normalize_amount(amount),
        "use_chip": normalize_optional_str(use_chip),
        "merchant_name": normalize_optional_str(merchant_name),
        "merchant_city": normalize_optional_str(merchant_city),
        "merchant_state": normalize_optional_str(merchant_state),
        "zip": normalize_zip(zip_code),
        "mcc": normalize_optional_str(mcc),
        "errors": normalize_optional_str(errors),
        "is_fraud": normalize_is_fraud(is_fraud),
    }
    return event


def _validate_settings(cfg: Settings, max_retries: int) -> None:
    if cfg.producer_min_delay_s < 0 or cfg.producer_max_delay_s < 0:
        raise ValueError("Khoảng nghỉ producer không được âm.")
    if cfg.producer_min_delay_s > cfg.producer_max_delay_s:
        raise ValueError(
            f"PRODUCER_MIN_DELAY_S ({cfg.producer_min_delay_s}) > "
            f"PRODUCER_MAX_DELAY_S ({cfg.producer_max_delay_s})"
        )
    if cfg.producer_max_rows is not None and cfg.producer_max_rows < 0:
        raise ValueError(f"PRODUCER_MAX_ROWS không hợp lệ: {cfg.producer_max_rows}")
    if max_retries < 0:
        raise ValueError(f"PRODUCER_MAX_RETRIES không được âm: {max_retries}")


def _write_audit_entry(audit_handle: Any | None, entry: dict[str, Any]) -> None:
    if audit_handle is not None:
        audit_handle.write(json.dumps(entry, ensure_ascii=False) + "\n")
        audit_handle.flush()


def _send_event_with_retry(
    kafka_producer: Any,
    *,
    topic: str,
    key_bytes: bytes,
    payload: bytes,
    run_id: str,
    row_num: int,
    event_id: str,
    max_retries: int,
    retry_sleep_fn: Callable[[float], None],
) -> str | None:
    """Gửi 1 sự kiện lên Kafka có retry giới hạn, giữ nguyên payload (event_id, read_at, fx_date).

    Trả về None nếu gửi thành công, hoặc chuỗi mô tả lỗi cuối cùng nếu hết lượt retry.
    """
    max_attempts = max_retries + 1
    last_error = "unknown error"

    for attempt in range(1, max_attempts + 1):
        callback_errors: list[str] = []

        def _on_delivery(
            err: KafkaError | None,
            msg: Message,
            _errs: list[str] = callback_errors,
        ) -> None:
            if err is not None:
                _errs.append(f"topic={msg.topic()} key={msg.key()!r} error={err}")

        try:
            enqueued = False
            for _ in range(MAX_BUFFER_POLLS):
                try:
                    kafka_producer.produce(
                        topic,
                        key=key_bytes,
                        value=payload,
                        on_delivery=_on_delivery,
                    )
                    enqueued = True
                    break
                except BufferError:
                    kafka_producer.poll(1.0)

            if not enqueued:
                raise BufferError("hàng đợi local của producer vẫn đầy sau khi poll")

            remaining = kafka_producer.flush(10.0)
            if remaining > 0:
                last_error = f"flush timeout (còn {remaining} message chưa xác nhận)"
                purge_fn = getattr(kafka_producer, "purge", None)
                if callable(purge_fn):
                    purge_fn()
                    kafka_producer.poll(0)
            elif callback_errors:
                last_error = callback_errors[0]
            else:
                return None
        except (KafkaException, BufferError) as exc:
            last_error = str(exc)

        logger.warning(
            "Gửi Kafka thất bại (lần %d/%d): run_id=%s row=%d event_id=%s error=%s",
            attempt,
            max_attempts,
            run_id,
            row_num,
            event_id,
            last_error,
        )
        if attempt < max_attempts:
            backoff_s = min(0.5 * (2 ** (attempt - 1)), 5.0)
            retry_sleep_fn(backoff_s)

    logger.error(
        "Bỏ cuộc sau %d lần gửi Kafka thất bại: run_id=%s row=%d event_id=%s error=%s",
        max_attempts,
        run_id,
        row_num,
        event_id,
        last_error,
    )
    return last_error


def run_producer(
    cfg: Settings = settings,
    *,
    max_retries: int | None = None,
    log_dir: Path | None = None,
    producer_factory: Callable[[dict[str, Any]], Any] | None = None,
    sleep_fn: Callable[[float], None] | None = None,
    retry_sleep_fn: Callable[[float], None] | None = None,
    now_fn: Callable[[ZoneInfo], datetime] = datetime.now,
) -> ProducerStats:
    """Đọc từng dòng CSV và gửi sự kiện JSON lên Kafka."""
    retries = (
        max_retries
        if max_retries is not None
        else int(os.getenv("PRODUCER_MAX_RETRIES", str(DEFAULT_MAX_RETRIES)))
    )
    _validate_settings(cfg, retries)

    csv_path = Path(cfg.csv_path)
    if not csv_path.is_file():
        raise FileNotFoundError(f"Không tìm thấy file CSV nguồn: {csv_path}")

    tz = ZoneInfo(cfg.timezone)
    raw_run_id = cfg.run_id if cfg.run_id is not None else generate_run_id(now_fn(tz))
    run_id = validate_run_id(raw_run_id)
    source_file_id = compute_source_file_id(csv_path)

    expected_cols = len(SOURCE_COLUMNS)
    expected_event_keys = list(EVENT_FIELDS.keys())
    actual_factory = producer_factory if producer_factory is not None else Producer
    actual_sleep = sleep_fn if sleep_fn is not None else time.sleep
    backoff_sleep = retry_sleep_fn if retry_sleep_fn is not None else actual_sleep

    log_file_path: Path | None = None
    audit_handle: Any | None = None
    if log_dir is not None:
        log_dir.mkdir(parents=True, exist_ok=True)
        log_file_path = log_dir / f"producer_{run_id}.jsonl"

    # utf-8-sig: CSV lưu từ Excel có BOM ở đầu, nếu không bỏ thì header thành '﻿User'.
    with csv_path.open(mode="r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        try:
            header = next(reader)
        except StopIteration as exc:
            raise ValueError(f"File CSV rỗng: {csv_path}") from exc

        if header != SOURCE_COLUMNS:
            raise ValueError(
                f"Header CSV không khớp SOURCE_COLUMNS: nhận {header}, cần {SOURCE_COLUMNS}"
            )

        if log_file_path is not None:
            audit_handle = log_file_path.open(mode="a", encoding="utf-8")

        kafka_producer = actual_factory(
            {
                "bootstrap.servers": cfg.kafka_bootstrap,
                "acks": "all",
                "enable.idempotence": True,
            }
        )
        started_at = now_fn(tz).isoformat(timespec="seconds")
        logger.info(
            "Bắt đầu producer: run_id=%s csv=%s source_file_id=%s topic=%s bootstrap=%s",
            run_id,
            csv_path.as_posix(),
            source_file_id,
            cfg.kafka_topic,
            cfg.kafka_bootstrap,
        )
        _write_audit_entry(
            audit_handle,
            {
                "type": "run_start",
                "run_id": run_id,
                "csv_path": csv_path.as_posix(),
                "source_file_id": source_file_id,
                "topic": cfg.kafka_topic,
                "started_at": started_at,
            },
        )

        rows_read = 0
        events_sent = 0
        rows_skipped = 0
        interrupted = False
        last_row_num = 0
        delivery_errors: list[str] = []

        try:
            row_num = 0
            while True:
                if cfg.producer_max_rows is not None and events_sent >= cfg.producer_max_rows:
                    break

                try:
                    row = next(reader)
                except StopIteration:
                    break
                except csv.Error as csv_exc:
                    row_num += 1
                    rows_read += 1
                    rows_skipped += 1
                    last_row_num = row_num
                    reason = f"lỗi cú pháp CSV ({csv_exc})"
                    logger.warning(
                        "Bỏ qua dòng không đọc được: run_id=%s row=%d reason=%s",
                        run_id,
                        row_num,
                        reason,
                    )
                    _write_audit_entry(
                        audit_handle,
                        {
                            "type": "skipped_row",
                            "run_id": run_id,
                            "source_file_id": source_file_id,
                            "source_row_number": row_num,
                            "reason": reason,
                            "got_cols": None,
                            "expected_cols": expected_cols,
                            "logged_at": now_fn(tz).isoformat(timespec="seconds"),
                        },
                    )
                    continue

                row_num += 1
                rows_read += 1
                last_row_num = row_num

                if len(row) != expected_cols:
                    rows_skipped += 1
                    reason = (
                        "dòng trống (0 cột)"
                        if not row
                        else f"sai số cột (nhận {len(row)}, cần {expected_cols})"
                    )
                    logger.warning(
                        "Bỏ qua dòng %s: run_id=%s row=%d got_cols=%d expected_cols=%d",
                        reason,
                        run_id,
                        row_num,
                        len(row),
                        expected_cols,
                    )
                    _write_audit_entry(
                        audit_handle,
                        {
                            "type": "skipped_row",
                            "run_id": run_id,
                            "source_file_id": source_file_id,
                            "source_row_number": row_num,
                            "reason": reason,
                            "got_cols": len(row),
                            "expected_cols": expected_cols,
                            "logged_at": now_fn(tz).isoformat(timespec="seconds"),
                        },
                    )
                    continue

                if events_sent > 0 and cfg.producer_max_delay_s > 0:
                    delay_s = random.uniform(cfg.producer_min_delay_s, cfg.producer_max_delay_s)
                    actual_sleep(delay_s)

                # Tạo sự kiện 1 lần trước vòng retry để giữ nguyên event_id, read_at, fx_date.
                read_time = now_fn(tz)
                event = build_event(
                    row,
                    run_id=run_id,
                    source_file_id=source_file_id,
                    source_row_number=row_num,
                    read_time=read_time,
                )
                if list(event.keys()) != expected_event_keys:
                    raise RuntimeError("Thứ tự hoặc tập trường sự kiện lệch EVENT_FIELDS")

                key_str = make_message_key(event["user_id"], event["card_id"])
                payload = json.dumps(event, ensure_ascii=False).encode("utf-8")

                send_err = _send_event_with_retry(
                    kafka_producer,
                    topic=cfg.kafka_topic,
                    key_bytes=key_str.encode("utf-8"),
                    payload=payload,
                    run_id=run_id,
                    row_num=row_num,
                    event_id=event["event_id"],
                    max_retries=retries,
                    retry_sleep_fn=backoff_sleep,
                )
                if send_err is not None:
                    delivery_errors.append(send_err)
                    _write_audit_entry(
                        audit_handle,
                        {
                            "type": "delivery_error",
                            "run_id": run_id,
                            "source_file_id": source_file_id,
                            "source_row_number": row_num,
                            "event_id": event["event_id"],
                            "attempts": retries + 1,
                            "error": send_err,
                            "logged_at": now_fn(tz).isoformat(timespec="seconds"),
                        },
                    )
                    break

                events_sent += 1
                logger.info(
                    "Đã phát dòng %d: event_id=%s key=%s amount_usd=%s fx_date=%s",
                    row_num,
                    event["event_id"],
                    key_str,
                    event["amount_usd"],
                    event["fx_date"],
                )
        except KeyboardInterrupt:
            interrupted = True
            logger.warning(
                "Nhận Ctrl+C, dừng giữa chừng sau dòng %d (run_id=%s). "
                "Đang flush các message còn lại...",
                last_row_num,
                run_id,
            )
        finally:
            remaining = kafka_producer.flush(15.0)
            _write_audit_entry(
                audit_handle,
                {
                    "type": "run_summary",
                    "run_id": run_id,
                    "source_file_id": source_file_id,
                    "rows_read": rows_read,
                    "events_sent": events_sent,
                    "rows_skipped": rows_skipped,
                    "delivery_errors": len(delivery_errors),
                    "interrupted": interrupted,
                    "finished_at": now_fn(tz).isoformat(timespec="seconds"),
                },
            )
            if audit_handle is not None:
                audit_handle.close()
            if remaining > 0 and not delivery_errors:
                raise RuntimeError(f"Còn {remaining} message chưa flush được lên Kafka")

    if delivery_errors:
        raise RuntimeError(
            f"Có {len(delivery_errors)} message gửi lỗi, ví dụ: {delivery_errors[0]}"
        )

    logger.info(
        "%s producer: run_id=%s rows_read=%d events_sent=%d rows_skipped=%d log_file=%s",
        "Dừng giữa chừng" if interrupted else "Hoàn tất",
        run_id,
        rows_read,
        events_sent,
        rows_skipped,
        log_file_path.as_posix() if log_file_path else "none",
    )
    return ProducerStats(
        run_id=run_id,
        source_file_id=source_file_id,
        rows_read=rows_read,
        events_sent=events_sent,
        rows_skipped=rows_skipped,
        interrupted=interrupted,
        log_file=log_file_path.as_posix() if log_file_path else None,
    )


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Kafka Producer phát giao dịch thẻ tín dụng.")
    parser.add_argument("--csv-path", help="Ghi đè đường dẫn file CSV nguồn (CSV_PATH).")
    parser.add_argument("--run-id", help="Ghi đè mã phiên chạy (RUN_ID).")
    parser.add_argument("--max-rows", type=int, help="Giới hạn số sự kiện gửi (PRODUCER_MAX_ROWS).")
    parser.add_argument(
        "--max-retries",
        type=int,
        help=f"Số lần retry tối đa khi gửi lỗi (mặc định {DEFAULT_MAX_RETRIES}).",
    )
    parser.add_argument(
        "--log-dir",
        default=os.getenv("PRODUCER_LOG_DIR", "logs"),
        help="Thư mục lưu nhật ký phiên chạy (mặc định: logs).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    args = _parse_args(argv)
    overrides: dict[str, Any] = {}
    if args.csv_path:
        overrides["csv_path"] = args.csv_path
    if args.run_id:
        overrides["run_id"] = args.run_id
    if args.max_rows is not None:
        overrides["producer_max_rows"] = args.max_rows

    cfg = replace(settings, **overrides) if overrides else settings
    log_dir = Path(args.log_dir) if args.log_dir else None

    try:
        stats = run_producer(cfg, max_retries=args.max_retries, log_dir=log_dir)
    except Exception as exc:  # noqa: BLE001
        logger.error("Producer dừng do lỗi: %s", exc)
        return 1
    # 130 = mã quy ước khi bị Ctrl+C, để Makefile/Airflow không coi là đã phát hết file.
    return 130 if stats.interrupted else 0


if __name__ == "__main__":
    sys.exit(main())
