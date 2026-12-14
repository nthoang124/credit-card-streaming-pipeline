"""Ca kiểm thử B6 trên Spark (chạy bằng make test-spark trong cc-spark-master):

Xác nhận khi phiên chạy qua nửa đêm (2026-12-14 -> 2026-12-15) và cả API lẫn scraping
ngày 2026-12-15 đều lỗi (chưa có rate.json của 2026-12-15 trên HDFS), Spark dùng tỷ giá
ngày gần nhất trước đó (2026-12-14) và ghi fx_date="2026-12-14" vào bản ghi accepted.
"""

from __future__ import annotations

import json
from decimal import Decimal

from streaming.classification import classify_messages
from streaming.exchange_rate import enrich_accepted, read_fx_rates


def _make_event_json(event_id: str, read_at: str, fx_date: str, amount_usd: str) -> str:
    return json.dumps(
        {
            "schema_version": 1,
            "event_id": event_id,
            "run_id": "run_b6_midnight",
            "source_file_id": "61c4ed49a98bf924",
            "source_row_number": 1 if fx_date == "2026-12-14" else 2,
            "read_at": read_at,
            "fx_date": fx_date,
            "transaction_date": "2002-09-01",
            "transaction_time": "06:21:00",
            "user_id": "0",
            "card_id": "0",
            "amount_usd": amount_usd,
            "use_chip": "Swipe Transaction",
            "merchant_name": "3527213246127876953",
            "merchant_city": "La Verne",
            "merchant_state": "CA",
            "zip": "91750",
            "mcc": "5300",
            "errors": None,
            "is_fraud": False,
        }
    )


def test_b6_spark_uses_previous_day_rate_when_new_day_fx_missing(spark, tmp_path) -> None:
    # Chỉ có tỷ giá ngày 2026-12-14; ngày 2026-12-15 cả API và scraping đều lỗi nên không có file
    rate_dir = tmp_path / "fx_rates" / "fx_date=2026-12-14"
    rate_dir.mkdir(parents=True)
    (rate_dir / "rate.json").write_text(
        json.dumps(
            {
                "fx_date": "2026-12-14",
                "base_currency": "USD",
                "quote_currency": "VND",
                "rate_type": "buy_transfer",
                "rate": "25900.00",
                "source": "vietcombank",
                "retrieval_method": "api",
                "fetched_at": "2026-12-14T00:05:01+07:00",
                "source_published_at": "2026-12-14T00:00:00+07:00",
                "source_reference": "https://portal.vietcombank.com.vn/pXML.aspx",
            }
        )
        + "\n",
        encoding="utf-8",
    )

    ev_day1 = _make_event_json(
        "ev_before_midnight", "2026-12-14T23:59:59+07:00", "2026-12-14", "10.00"
    )
    ev_day2 = _make_event_json(
        "ev_after_midnight", "2026-12-15T00:00:02+07:00", "2026-12-15", "20.00"
    )
    raw_messages = spark.createDataFrame(
        [(ev_day1,), (ev_day2,)],
        "raw_value string",
    )

    classified = classify_messages(raw_messages)
    accepted = classified.where("status = 'ACCEPTED'")
    rates = read_fx_rates(spark, str(tmp_path / "fx_rates"))
    enriched = enrich_accepted(accepted, rates).collect()

    by_id = {row.event_id: row for row in enriched}
    assert set(by_id.keys()) == {"ev_before_midnight", "ev_after_midnight"}

    # Giao dịch đọc trước 00:00 dùng tỷ giá ngày 2026-12-14
    assert by_id["ev_before_midnight"].fx_date == "2026-12-14"
    assert by_id["ev_before_midnight"].fx_rate == Decimal("25900.000000")
    assert by_id["ev_before_midnight"].amount_vnd == Decimal("259000")

    # Giao dịch đọc sau 00:00 (Producer gửi fx_date=2026-12-15) tự lùi về tỷ giá ngày 2026-12-14
    # và ghi nhận fx_date="2026-12-14" trong bảng accepted để truy vết
    assert by_id["ev_after_midnight"].fx_date == "2026-12-14"
    assert by_id["ev_after_midnight"].fx_rate == Decimal("25900.000000")
    assert by_id["ev_after_midnight"].amount_vnd == Decimal("518000")
