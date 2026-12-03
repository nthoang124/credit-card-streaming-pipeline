"""Kafka Producer đọc từng dòng CSV giao dịch và phát sự kiện JSON (Task B2).

    docker compose run --rm tools python -m producer.main
    docker compose run --rm -e PRODUCER_MAX_ROWS=10 tools python -m producer.main
"""

from __future__ import annotations

import csv
import hashlib
import json
import logging
import random
import re
import sys
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from confluent_kafka import KafkaError, Message, Producer

from common.config import Settings, settings
from common.schemas import EVENT_FIELDS, SCHEMA_VERSION, SOURCE_COLUMNS

logger = logging.getLogger("producer")

_PLAIN_DECIMAL_RE = re.compile(r"[+-]?(\d+(\.\d*)?|\.\d+)")


@dataclass(frozen=True)
class ProducerStats:
    run_id: str
    source_file_id: str
    rows_read: int
    events_sent: int
    rows_skipped: int
    interrupted: bool = False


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
    """Chuỗi ZIP, bỏ đuôi '.0' nếu có; rỗng thành None."""
    val = raw.strip()
    if val == "":
        return None
    if val.endswith(".0") and len(val) > 2:
        return val[:-2]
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


def _validate_settings(cfg: Settings) -> None:
    if cfg.producer_min_delay_s < 0 or cfg.producer_max_delay_s < 0:
        raise ValueError("Khoảng nghỉ producer không được âm.")
    if cfg.producer_min_delay_s > cfg.producer_max_delay_s:
        raise ValueError(
            f"PRODUCER_MIN_DELAY_S ({cfg.producer_min_delay_s}) > "
            f"PRODUCER_MAX_DELAY_S ({cfg.producer_max_delay_s})"
        )
    if cfg.producer_max_rows is not None and cfg.producer_max_rows < 0:
        raise ValueError(f"PRODUCER_MAX_ROWS không hợp lệ: {cfg.producer_max_rows}")


def run_producer(
    cfg: Settings = settings,
    *,
    producer_factory: Callable[[dict[str, Any]], Any] = Producer,
    sleep_fn: Callable[[float], None] = time.sleep,
    now_fn: Callable[[ZoneInfo], datetime] = datetime.now,
) -> ProducerStats:
    """Đọc từng dòng CSV và gửi sự kiện JSON lên Kafka."""
    _validate_settings(cfg)
    csv_path = Path(cfg.csv_path)
    if not csv_path.is_file():
        raise FileNotFoundError(f"Không tìm thấy file CSV nguồn: {csv_path}")

    tz = ZoneInfo(cfg.timezone)
    run_id = cfg.run_id or generate_run_id(now_fn(tz))
    source_file_id = compute_source_file_id(csv_path)

    expected_cols = len(SOURCE_COLUMNS)
    expected_event_keys = list(EVENT_FIELDS.keys())
    delivery_errors: list[str] = []

    def _on_delivery(err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            err_text = f"topic={msg.topic()} key={msg.key()!r} error={err}"
            logger.error("Gửi Kafka thất bại: %s", err_text)
            delivery_errors.append(err_text)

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

        kafka_producer = producer_factory({"bootstrap.servers": cfg.kafka_bootstrap})
        logger.info(
            "Bắt đầu producer: run_id=%s csv=%s source_file_id=%s topic=%s bootstrap=%s",
            run_id,
            csv_path.as_posix(),
            source_file_id,
            cfg.kafka_topic,
            cfg.kafka_bootstrap,
        )

        rows_read = 0
        events_sent = 0
        rows_skipped = 0
        interrupted = False
        last_row_num = 0

        try:
            for row_num, row in enumerate(reader, start=1):
                if cfg.producer_max_rows is not None and events_sent >= cfg.producer_max_rows:
                    break

                rows_read += 1
                last_row_num = row_num
                if len(row) != expected_cols:
                    rows_skipped += 1
                    reason = "dòng trống" if not row else "sai số cột"
                    logger.warning(
                        "Bỏ qua dòng %s: run_id=%s row=%d got_cols=%d expected_cols=%d",
                        reason,
                        run_id,
                        row_num,
                        len(row),
                        expected_cols,
                    )
                    continue

                if events_sent > 0 and cfg.producer_max_delay_s > 0:
                    delay_s = random.uniform(cfg.producer_min_delay_s, cfg.producer_max_delay_s)
                    sleep_fn(delay_s)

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

                while True:
                    try:
                        kafka_producer.produce(
                            cfg.kafka_topic,
                            key=key_str.encode("utf-8"),
                            value=payload,
                            on_delivery=_on_delivery,
                        )
                        break
                    except BufferError:
                        kafka_producer.poll(1.0)

                kafka_producer.poll(0)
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
            if remaining > 0:
                raise RuntimeError(f"Còn {remaining} message chưa flush được lên Kafka")

    if delivery_errors:
        raise RuntimeError(
            f"Có {len(delivery_errors)} message gửi lỗi, ví dụ: {delivery_errors[0]}"
        )

    logger.info(
        "%s producer: run_id=%s rows_read=%d events_sent=%d rows_skipped=%d",
        "Dừng giữa chừng" if interrupted else "Hoàn tất",
        run_id,
        rows_read,
        events_sent,
        rows_skipped,
    )
    return ProducerStats(
        run_id=run_id,
        source_file_id=source_file_id,
        rows_read=rows_read,
        events_sent=events_sent,
        rows_skipped=rows_skipped,
        interrupted=interrupted,
    )


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    try:
        stats = run_producer()
    except Exception as exc:  # noqa: BLE001
        logger.error("Producer dừng do lỗi: %s", exc)
        return 1
    # 130 = mã quy ước khi bị Ctrl+C, để Makefile/Airflow không coi là đã phát hết file.
    return 130 if stats.interrupted else 0


if __name__ == "__main__":
    sys.exit(main())
