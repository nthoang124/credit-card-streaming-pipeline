"""Kiểm tra và thống kê chi tiết file CSV giao dịch nguồn (Task B1 / hỗ trợ đối soát B9).

docker compose run --rm tools python scripts/inspect_csv.py
docker compose run --rm tools python scripts/inspect_csv.py <duong_dan_csv>
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import re
import sys
from collections import Counter
from dataclasses import asdict, dataclass
from decimal import Decimal
from pathlib import Path

from common.config import settings
from common.schemas import SOURCE_COLUMNS
from producer.main import (
    compute_source_file_id,
    normalize_amount,
    normalize_date,
    normalize_is_fraud,
    normalize_time,
)


@dataclass(frozen=True)
class CsvAuditSummary:
    file_path: str
    source_file_id: str
    total_rows: int
    bad_column_rows: list[tuple[int, int]]
    date_min: str | None
    date_max: str | None
    time_formats: dict[str, int]
    users: dict[str, int]
    user_cards: dict[str, int]
    unique_merchants: int
    negative_merchants: int
    unique_mccs: int
    use_chips: dict[str, int]
    amount_min: str | None
    amount_max: str | None
    total_amount_usd: str
    zero_amount_rows: int
    comma_amount_rows: int
    negative_amount_rows: int
    negative_accepted_rows: int
    negative_error_rows: int
    negative_fraud_rows: int
    negative_sample_raw: list[str]
    negative_top_mccs: list[tuple[str, int]]
    errors_non_empty_rows: int
    errors_with_comma_rows: int
    errors_breakdown: dict[str, int]
    fraud_counts: dict[str, int]
    fraud_and_error_rows: int
    empty_city_rows: int
    online_city_rows: int
    empty_state_rows: int
    foreign_states: dict[str, int]
    empty_zip_rows: int
    non_dot0_zip_rows: int
    short_zip_rows: int
    spark_expected: dict[str, int]
    accepted_amount_usd: str


# Các hàm dưới đây kiểm tra giá trị SAU KHI producer chuẩn hóa (đúng những gì Spark nhận),
# không kiểm tra chuỗi CSV gốc, để số dự kiến khớp với phân loại thật ở Spark.
_EVENT_TIME_RE = re.compile(r"(\d{2}):(\d{2}):(\d{2})")
_EVENT_AMOUNT_RE = re.compile(r"-?\d+(\.\d+)?")


def _parse_event_date(value: str | None) -> dt.date | None:
    if value is None:
        return None
    try:
        return dt.date.fromisoformat(value)
    except ValueError:
        return None


def _is_valid_event_time(value: str | None) -> bool:
    match = _EVENT_TIME_RE.fullmatch(value or "")
    if match is None:
        return False
    hour, minute, second = (int(g) for g in match.groups())
    return hour <= 23 and minute <= 59 and second <= 59


def _parse_event_amount(value: str | None) -> Decimal | None:
    if value is None or not _EVENT_AMOUNT_RE.fullmatch(value):
        return None
    return Decimal(value)


def inspect_csv_file(csv_path: Path) -> CsvAuditSummary:
    if not csv_path.is_file():
        raise FileNotFoundError(f"Không tìm thấy file CSV: {csv_path}")

    source_file_id = compute_source_file_id(csv_path)

    total_rows = 0
    bad_column_rows: list[tuple[int, int]] = []
    dates: list[dt.date] = []
    time_formats: Counter[str] = Counter()
    users: Counter[str] = Counter()
    user_cards: Counter[str] = Counter()
    merchants: set[str] = set()
    neg_merchants: set[str] = set()
    mccs: set[str] = set()
    use_chips: Counter[str] = Counter()

    valid_amounts: list[Decimal] = []
    zero_amount_rows = 0
    comma_amount_rows = 0
    negative_amount_rows = 0
    negative_accepted_rows = 0
    negative_error_rows = 0
    negative_fraud_rows = 0
    negative_sample_raw: list[str] = []
    negative_mccs: Counter[str] = Counter()

    errors_non_empty_rows = 0
    errors_with_comma_rows = 0
    errors_breakdown: Counter[str] = Counter()
    fraud_counts: Counter[str] = Counter()
    fraud_and_error_rows = 0

    empty_city_rows = 0
    online_city_rows = 0
    empty_state_rows = 0
    foreign_states: Counter[str] = Counter()
    empty_zip_rows = 0
    non_dot0_zip_rows = 0
    short_zip_rows = 0

    spark_expected: Counter[str] = Counter()
    accepted_amount_usd = Decimal("0.00")

    # utf-8-sig giống producer: bỏ BOM nếu CSV được lưu từ Excel
    with csv_path.open(mode="r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        try:
            header = next(reader)
        except StopIteration as exc:
            raise ValueError(f"File CSV rỗng: {csv_path}") from exc

        if header != SOURCE_COLUMNS:
            raise ValueError(f"Header không khớp SOURCE_COLUMNS: {header}")

        for row_num, row in enumerate(reader, start=1):
            total_rows += 1
            if len(row) != len(SOURCE_COLUMNS):
                bad_column_rows.append((row_num, len(row)))
                continue

            (
                user,
                card,
                year,
                month,
                day,
                tx_time,
                amount_raw,
                use_chip,
                merchant_name,
                merchant_city,
                merchant_state,
                zip_code,
                mcc,
                errors,
                is_fraud,
            ) = [col.strip() for col in row]

            users[user] += 1
            user_cards[f"{user}_{card}"] += 1
            use_chips[use_chip] += 1
            fraud_counts[is_fraud] += 1
            if merchant_name:
                merchants.add(merchant_name)
                if merchant_name.startswith("-"):
                    neg_merchants.add(merchant_name)
            if mcc:
                mccs.add(mcc)

            if not merchant_city:
                empty_city_rows += 1
            elif merchant_city == "ONLINE":
                online_city_rows += 1

            if not merchant_state:
                empty_state_rows += 1
            elif len(merchant_state) > 2:
                foreign_states[merchant_state] += 1

            if not zip_code:
                empty_zip_rows += 1
            else:
                if not zip_code.endswith(".0"):
                    non_dot0_zip_rows += 1
                zip_clean = zip_code[:-2] if zip_code.endswith(".0") else zip_code
                if len(zip_clean) < 5:
                    short_zip_rows += 1

            if errors:
                errors_non_empty_rows += 1
                errors_breakdown[errors] += 1
                if "," in errors:
                    errors_with_comma_rows += 1
                if is_fraud == "Yes":
                    fraud_and_error_rows += 1

            colon_count = tx_time.count(":")
            if colon_count == 1:
                time_label = "HH:mm"
            elif colon_count == 2:
                time_label = "HH:mm:ss"
            else:
                time_label = "other"
            time_formats[time_label] += 1

            # Chuẩn hóa đúng như producer rồi mới kiểm tra
            event_date = normalize_date(year, month, day)
            event_time = normalize_time(tx_time)
            event_amount = normalize_amount(amount_raw)
            event_is_fraud = normalize_is_fraud(is_fraud)

            parsed_date = _parse_event_date(event_date)
            if parsed_date is not None:
                dates.append(parsed_date)

            if "," in amount_raw:
                comma_amount_rows += 1
            parsed_amount = _parse_event_amount(event_amount)
            if parsed_amount is not None:
                valid_amounts.append(parsed_amount)

            if parsed_amount is not None:
                if parsed_amount == 0:
                    zero_amount_rows += 1
                elif parsed_amount < 0:
                    negative_amount_rows += 1
                    negative_mccs[mcc] += 1
                    if len(negative_sample_raw) < 5:
                        negative_sample_raw.append(amount_raw)
                    if is_fraud == "Yes":
                        negative_fraud_rows += 1
                    elif errors:
                        negative_error_rows += 1
                    else:
                        negative_accepted_rows += 1

            # Mô phỏng thứ tự phân loại của Spark theo DATA_CONTRACT mục 4.
            # INVALID_SCHEMA: trường bắt buộc (không null, mục 3.2) bị null sau chuẩn hóa.
            schema_invalid = (
                not user
                or not card
                or not merchant_name
                or event_date is None
                or event_time is None
                or event_amount is None
                or event_is_fraud is None
            )
            if schema_invalid:
                spark_expected["INVALID_SCHEMA"] += 1
            elif parsed_date is None or not _is_valid_event_time(event_time):
                spark_expected["INVALID_DATE"] += 1
            elif parsed_amount is None:
                spark_expected["INVALID_AMOUNT"] += 1
            elif is_fraud == "Yes":
                spark_expected["FRAUD"] += 1
            elif errors:
                spark_expected["SOURCE_ERROR"] += 1
            else:
                spark_expected["ACCEPTED"] += 1
                accepted_amount_usd += parsed_amount

    total_usd = sum(valid_amounts, Decimal("0.00"))
    return CsvAuditSummary(
        file_path=csv_path.as_posix(),
        source_file_id=source_file_id,
        total_rows=total_rows,
        bad_column_rows=bad_column_rows,
        date_min=min(dates).isoformat() if dates else None,
        date_max=max(dates).isoformat() if dates else None,
        time_formats=dict(time_formats),
        users=dict(users),
        user_cards=dict(sorted(user_cards.items())),
        unique_merchants=len(merchants),
        negative_merchants=len(neg_merchants),
        unique_mccs=len(mccs),
        use_chips=dict(use_chips),
        amount_min=str(min(valid_amounts)) if valid_amounts else None,
        amount_max=str(max(valid_amounts)) if valid_amounts else None,
        total_amount_usd=str(total_usd),
        zero_amount_rows=zero_amount_rows,
        comma_amount_rows=comma_amount_rows,
        negative_amount_rows=negative_amount_rows,
        negative_accepted_rows=negative_accepted_rows,
        negative_error_rows=negative_error_rows,
        negative_fraud_rows=negative_fraud_rows,
        negative_sample_raw=negative_sample_raw,
        negative_top_mccs=negative_mccs.most_common(5),
        errors_non_empty_rows=errors_non_empty_rows,
        errors_with_comma_rows=errors_with_comma_rows,
        errors_breakdown=dict(errors_breakdown.most_common()),
        fraud_counts=dict(fraud_counts),
        fraud_and_error_rows=fraud_and_error_rows,
        empty_city_rows=empty_city_rows,
        online_city_rows=online_city_rows,
        empty_state_rows=empty_state_rows,
        foreign_states=dict(foreign_states.most_common()),
        empty_zip_rows=empty_zip_rows,
        non_dot0_zip_rows=non_dot0_zip_rows,
        short_zip_rows=short_zip_rows,
        spark_expected={
            k: spark_expected.get(k, 0)
            for k in (
                "ACCEPTED",
                "FRAUD",
                "SOURCE_ERROR",
                "INVALID_SCHEMA",
                "INVALID_DATE",
                "INVALID_AMOUNT",
            )
        },
        accepted_amount_usd=str(accepted_amount_usd),
    )


def _print_report(s: CsvAuditSummary) -> None:
    print(f"=== KIỂM TRA CSV NGUỒN: {s.file_path} ===")
    print(f"source_file_id (sha256[:16]) : {s.source_file_id}")
    print(f"Tổng số dòng dữ liệu         : {s.total_rows:,}")
    print(f"Dòng sai số cột              : {len(s.bad_column_rows)}")
    print(f"Khoảng ngày giao dịch        : {s.date_min} -> {s.date_max}")
    print(f"Định dạng Time               : {s.time_formats}")
    print(f"User                         : {s.users}")
    print(f"Phân bố User_Card            : {s.user_cards}")
    print(
        f"Merchant duy nhất            : {s.unique_merchants} "
        f"(mã âm 64-bit: {s.negative_merchants}) | MCC duy nhất: {s.unique_mccs}"
    )
    print(f"Use Chip                     : {s.use_chips}")
    print("\n--- Số tiền (Amount) ---")
    print(f"Min -> Max (USD)             : {s.amount_min} -> {s.amount_max}")
    print(f"Tổng USD toàn file           : {s.total_amount_usd}")
    print(
        f"Dòng Amount âm               : {s.negative_amount_rows} "
        f"(accepted={s.negative_accepted_rows}, errors={s.negative_error_rows}, "
        f"fraud={s.negative_fraud_rows})"
    )
    print(f"Mẫu chuỗi âm gốc             : {s.negative_sample_raw}")
    print(f"Top MCC có số tiền âm        : {s.negative_top_mccs}")
    print(f"Dòng Amount = 0 / có dấu ',' : {s.zero_amount_rows} / {s.comma_amount_rows}")
    print("\n--- Lỗi nguồn (Errors?) & Gian lận (Is Fraud?) ---")
    print(
        f"Errors? khác rỗng            : {s.errors_non_empty_rows} "
        f"(có dấu phẩy trong chuỗi lỗi: {s.errors_with_comma_rows})"
    )
    print(f"Chi tiết Errors?             : {s.errors_breakdown}")
    print(
        f"Is Fraud?                    : {s.fraud_counts} "
        f"(vừa Fraud=Yes vừa có Errors?: {s.fraud_and_error_rows})"
    )
    print("\n--- Địa lý (Merchant City / State / Zip) ---")
    print(
        f"City trống / ONLINE          : {s.empty_city_rows} / {s.online_city_rows} | "
        f"State trống: {s.empty_state_rows}"
    )
    print(f"Quốc gia ngoài Mỹ (State)    : {s.foreign_states}")
    print(
        f"Zip trống / khác .0 / <5 số  : {s.empty_zip_rows} / "
        f"{s.non_dot0_zip_rows} / {s.short_zip_rows}"
    )
    print("\n--- Dự kiến phân loại ở Spark (đối soát B9 / A7) ---")
    for status, count in s.spark_expected.items():
        print(f"  {status:<16}: {count:,}")
    print(f"  Tổng USD accepted: {s.accepted_amount_usd}")
    # Bất biến 4 (DATA_CONTRACT mục 5): dòng đọc = sự kiện gửi Kafka + dòng lỗi trong log producer
    classified = sum(s.spark_expected.values())
    bad = len(s.bad_column_rows)
    status = "KHỚP" if classified + bad == s.total_rows else "LỆCH"
    print(
        f"  Đối soát: {s.total_rows:,} dòng = {classified:,} sự kiện"
        f" + {bad} dòng sai cột -> {status}"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Kiểm tra và thống kê file CSV giao dịch nguồn.")
    parser.add_argument(
        "csv_path",
        nargs="?",
        default=settings.csv_path,
        help="Đường dẫn tới file CSV (mặc định lấy từ CSV_PATH trong .env / config).",
    )
    parser.add_argument("--json", action="store_true", help="Xuất kết quả dạng JSON.")
    args = parser.parse_args(argv)

    try:
        summary = inspect_csv_file(Path(args.csv_path))
    except Exception as exc:  # noqa: BLE001
        print(f"LỖI: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(asdict(summary), ensure_ascii=False, indent=2))
    else:
        _print_report(summary)
    return 0


if __name__ == "__main__":
    sys.exit(main())
