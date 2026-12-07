import json
from decimal import Decimal

import pytest

from streaming.exchange_rate import enrich_accepted, read_fx_rates


def write_rate(root, day, rate, rate_type="buy_transfer"):
    partition = root / f"fx_date={day}"
    partition.mkdir()
    (partition / "rate.json").write_text(
        json.dumps(
            {
                "fx_date": day,
                "rate": rate,
                "source": "vietcombank",
                "base_currency": "USD",
                "quote_currency": "VND",
                "rate_type": rate_type,
            }
        ),
        encoding="utf-8",
    )


def test_reads_latest_eligible_rate_each_batch(spark, tmp_path):
    write_rate(tmp_path, "2026-12-02", "25000")
    write_rate(tmp_path, "2026-12-03", "27000", rate_type="sell")
    write_rate(tmp_path, "2026-12-05", "26000")
    (tmp_path / "ignored.json").write_text("{}", encoding="utf-8")
    accepted = spark.createDataFrame(
        [
            ("same-day", "2026-12-02", "10.00"),
            ("fallback", "2026-12-04", "-5.00"),
            ("next-rate", "2026-12-05", "10.00"),
        ],
        "event_id string, fx_date string, amount_usd string",
    )

    def convert():
        rates = read_fx_rates(spark, str(tmp_path))
        rows = enrich_accepted(accepted, rates).collect()
        return {row.event_id: (row.fx_date, row.amount_vnd) for row in rows}

    assert convert() == {
        "same-day": ("2026-12-02", Decimal("250000")),
        "fallback": ("2026-12-02", Decimal("-125000")),
        "next-rate": ("2026-12-05", Decimal("260000")),
    }

    # Tỷ giá mới chỉ áp dụng từ ngày của bản ghi, kể cả khi batch được đọc lại.
    (tmp_path / "fx_date=2026-12-03" / "rate.json").unlink()
    (tmp_path / "fx_date=2026-12-03").rmdir()
    write_rate(tmp_path, "2026-12-03", "25500")
    assert convert()["fallback"] == ("2026-12-03", Decimal("-127500"))


def test_half_up_rounds_exact_ties_without_double_rounding(spark, tmp_path):
    write_rate(tmp_path, "2026-12-02", "250049.999999")
    write_rate(tmp_path, "2026-12-03", "25000.500000")
    accepted = spark.createDataFrame(
        [
            ("below-tie", "2026-12-02", "0.01"),
            ("positive-tie", "2026-12-03", "1.00"),
            ("negative-tie", "2026-12-03", "-1.00"),
        ],
        "event_id string, fx_date string, amount_usd string",
    )
    result = enrich_accepted(accepted, read_fx_rates(spark, str(tmp_path))).collect()
    assert {row.event_id: row.amount_vnd for row in result} == {
        "below-tie": Decimal("2500"),
        "positive-tie": Decimal("25001"),
        "negative-tie": Decimal("-25001"),
    }


@pytest.mark.parametrize("has_future_rate", [False, True])
def test_fails_if_no_eligible_rate(spark, tmp_path, has_future_rate):
    if has_future_rate:
        write_rate(tmp_path, "2026-12-05", "25000")
    accepted = spark.createDataFrame(
        [("missing-rate", "2026-12-04", "10.00")],
        "event_id string, fx_date string, amount_usd string",
    )
    with pytest.raises(ValueError, match="event_id=missing-rate"):
        enrich_accepted(accepted, read_fx_rates(spark, str(tmp_path)))
