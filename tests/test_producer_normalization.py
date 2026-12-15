"""Unit test toàn diện cho các hàm chuẩn hóa định dạng ở Producer (Task B8).

Theo quyết định M0 (DATA_CONTRACT.md mục 4): producer chỉ chuẩn hóa định dạng,
không kiểm tra nghiệp vụ; giá trị không chuẩn hóa được phải gửi nguyên văn
(riêng is_fraud khác Yes/No gửi null) để Spark phân loại.
"""

from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from common.schemas import EVENT_FIELDS
from producer.main import (
    build_event,
    make_message_key,
    normalize_amount,
    normalize_date,
    normalize_is_fraud,
    normalize_optional_str,
    normalize_time,
    normalize_zip,
)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        # Hợp lệ: bỏ '$', dấu phẩy, giữ dấu âm, 2 chữ số thập phân (không làm tròn nếu >2 số lẻ)
        ("$134.09", "134.09"),
        (" $1,234.5 ", "1234.50"),
        ("$1,000,000.00", "1000000.00"),
        ("$-99.00", "-99.00"),
        ("-$5", "-5.00"),
        ("$0", "0.00"),
        ("-0.00", "0.00"),
        (".5", "0.50"),
        ("10.", "10.00"),
        ("$10.125", "10.125"),
        # Rỗng -> None
        ("", None),
        ("   ", None),
        # Sai định dạng -> gửi nguyên văn để Spark gán INVALID_AMOUNT
        ("$abc", "$abc"),
        ("  $abc  ", "$abc"),
        ("$1e3", "$1e3"),
        ("$1_000", "$1_000"),
        ("NaN", "NaN"),
        ("Infinity", "Infinity"),
        ("$", "$"),
        ("12..34", "12..34"),
        ("100 USD", "100 USD"),
    ],
)
def test_normalize_amount_cases(raw: str, expected: str | None) -> None:
    assert normalize_amount(raw) == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        # HH:mm -> HH:mm:ss
        ("06:21", "06:21:00"),
        ("6:21", "06:21:00"),
        ("00:00", "00:00:00"),
        ("23:59", "23:59:00"),
        ("  09:05  ", "09:05:00"),
        # Đã có giây HH:mm:ss
        ("06:21:05", "06:21:05"),
        ("6:21:05", "06:21:05"),
        # Giá trị vượt khung giờ nhưng đúng dạng số -> chỉ đổi định dạng, Spark kiểm tra hợp lệ
        ("25:99", "25:99:00"),
        ("24:00:00", "24:00:00"),
        # Rỗng -> None
        ("", None),
        ("   ", None),
        # Không chuẩn hóa được -> gửi nguyên văn
        ("abc", "abc"),
        ("12:3", "12:3"),
        ("123:45", "123:45"),
        ("06:21:5", "06:21:5"),
        ("06:21:00:00", "06:21:00:00"),
        ("-1:00", "-1:00"),
    ],
)
def test_normalize_time_cases(raw: str, expected: str | None) -> None:
    assert normalize_time(raw) == expected


@pytest.mark.parametrize(
    ("year", "month", "day", "expected"),
    [
        # Ghép YYYY-MM-DD có đệm 0
        ("2002", "9", "1", "2002-09-01"),
        ("2020", "02", "29", "2020-02-29"),
        (" 2024 ", " 12 ", " 31 ", "2024-12-31"),
        # Ngày không tồn tại theo lịch -> vẫn ghép đệm 0, không chặn ở producer
        ("2002", "2", "30", "2002-02-30"),
        ("2023", "13", "45", "2023-13-45"),
        # Cả 3 trống -> None
        ("", "", "", None),
        ("  ", "", " ", None),
        # Không phải số nguyên dương -> gửi nguyên văn "<Year>-<Month>-<Day>"
        ("2002", "abc", "1", "2002-abc-1"),
        ("2002", "", "1", "2002--1"),
        ("-2002", "9", "1", "-2002-9-1"),
        ("2002.0", "9", "1", "2002.0-9-1"),
    ],
)
def test_normalize_date_cases(year: str, month: str, day: str, expected: str | None) -> None:
    assert normalize_date(year, month, day) == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        # Cắt đuôi .0 và giữ số 0 đầu
        ("91750.0", "91750"),
        ("02110.0", "02110"),
        # ZIP mất số 0 đầu trong CSV nguồn (NJ, MA) -> đệm lại đủ 5 số
        (" 8053.0 ", "08053"),
        ("1536.0", "01536"),
        ("8053", "08053"),
        ("501.0", "00501"),
        # Không có đuôi .0 hoặc dạng chuỗi quốc tế -> giữ nguyên văn
        ("91750", "91750"),
        ("02110", "02110"),
        ("91750.5", "91750.5"),
        ("SW1A 1AA", "SW1A 1AA"),
        (".0", ".0"),
        # Rỗng -> None
        ("", None),
        ("   ", None),
    ],
)
def test_normalize_zip_cases(raw: str, expected: str | None) -> None:
    assert normalize_zip(raw) == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Yes", True),
        (" Yes ", True),
        ("No", False),
        (" No ", False),
        # Mọi giá trị khác (kể cả sai hoa/thường, số, rỗng) -> None để Spark gán INVALID_SCHEMA
        ("yes", None),
        ("no", None),
        ("YES", None),
        ("TRUE", None),
        ("1", None),
        ("0", None),
        ("Maybe", None),
        ("", None),
        ("   ", None),
    ],
)
def test_normalize_is_fraud_cases(raw: str, expected: bool | None) -> None:
    assert normalize_is_fraud(raw) is expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("  La Verne  ", "La Verne"),
        ("-727612092139916043", "-727612092139916043"),
        ("Bad PIN,Insufficient Balance", "Bad PIN,Insufficient Balance"),
        ("", None),
        ("   ", None),
    ],
)
def test_normalize_optional_str_cases(raw: str, expected: str | None) -> None:
    assert normalize_optional_str(raw) == expected


@pytest.mark.parametrize(
    ("user_id", "card_id", "expected"),
    [
        ("0", "3", "0_3"),
        ("007", "00", "007_00"),
        (None, "0", "_0"),
        ("0", None, "0_"),
        (None, None, "_"),
    ],
)
def test_make_message_key_cases(
    user_id: str | None, card_id: str | None, expected: str
) -> None:
    assert make_message_key(user_id, card_id) == expected


def test_build_event_passes_malformed_values_verbatim_for_spark() -> None:
    """Dòng chứa đồng thời nhiều giá trị nghiệp vụ sai vẫn đóng gói đủ 20 trường EVENT_FIELDS."""
    malformed_row = [
        " 0 ",
        " 4 ",
        "2002",
        "bad_month",
        "30",
        "not_a_time",
        "$bad_amount",
        "",
        "-727612092139916043",
        "",
        "",
        "02110.0",
        "5411",
        "Bad PIN,Technical Glitch",
        "Unknown",
    ]
    read_time = datetime(2026, 12, 14, 8, 0, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))

    event = build_event(
        malformed_row,
        run_id="run_b8_test",
        source_file_id="61c4ed49a98bf924",
        source_row_number=42,
        read_time=read_time,
    )

    assert list(event.keys()) == list(EVENT_FIELDS.keys())
    assert event["user_id"] == "0"
    assert event["card_id"] == "4"
    assert event["transaction_date"] == "2002-bad_month-30"
    assert event["transaction_time"] == "not_a_time"
    assert event["amount_usd"] == "$bad_amount"
    assert event["use_chip"] is None
    assert event["merchant_name"] == "-727612092139916043"
    assert event["merchant_city"] is None
    assert event["merchant_state"] is None
    assert event["zip"] == "02110"
    assert event["mcc"] == "5411"
    assert event["errors"] == "Bad PIN,Technical Glitch"
    assert event["is_fraud"] is None
