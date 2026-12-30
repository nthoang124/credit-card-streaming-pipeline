"""Test micro-batch trigger và coalesce(1) của Spark Streaming (Seminar 2 - Nguyên tắc 4)."""

from __future__ import annotations

import json
from dataclasses import replace

import pytest

from streaming import storage
from streaming.classification import classify_messages
from streaming.job import resolve_trigger_kwargs


def _make_event_json(event_id: str, row_num: int) -> str:
    return json.dumps(
        {
            "schema_version": 1,
            "event_id": event_id,
            "run_id": "run_20261204_090000_job",
            "source_file_id": "61c4ed49a98bf924",
            "source_row_number": row_num,
            "read_at": "2026-12-04T09:00:00+07:00",
            "fx_date": "2026-12-04",
            "transaction_date": "2002-02-28",
            "transaction_time": "06:21:00",
            "user_id": "0",
            "card_id": "0",
            "amount_usd": "10.00",
            "use_chip": "Swipe Transaction",
            "merchant_name": "-727612092139916043",
            "merchant_city": "La Verne",
            "merchant_state": "CA",
            "zip": "91750",
            "mcc": "5411",
            "errors": None,
            "is_fraud": False,
        }
    )


@pytest.mark.parametrize(
    ("interval", "expected"),
    [
        (None, {}),
        ("", {}),
        ("   ", {}),
        ("0", {}),
        ("0 seconds", {}),
        ("0s", {}),
        ("30 seconds", {"processingTime": "30 seconds"}),
        ("  15   seconds ", {"processingTime": "15 seconds"}),
        ("1 minute", {"processingTime": "1 minute"}),
    ],
)
def test_resolve_trigger_kwargs(interval: str | None, expected: dict[str, str]) -> None:
    assert resolve_trigger_kwargs(interval) == expected


def test_publish_csv_coalesces_multi_partition_batch_into_single_part_file(
    spark, tmp_path, monkeypatch
) -> None:
    """Batch có 3 partition Spark vẫn chỉ ghi đúng 1 part-file trên mỗi nhánh."""
    monkeypatch.setattr(
        storage, "settings", replace(storage.settings, hdfs_base_path=str(tmp_path))
    )
    rates = tmp_path / "reference/fx_rates/fx_date=2026-12-04"
    rates.mkdir(parents=True)
    (rates / "rate.json").write_text(
        json.dumps(
            {
                "fx_date": "2026-12-04",
                "rate": "25000",
                "base_currency": "USD",
                "quote_currency": "VND",
                "source": "vietcombank",
                "rate_type": "buy_transfer",
            }
        ),
        encoding="utf-8",
    )
    messages = [_make_event_json(f"ev-{i}", i) for i in range(1, 7)]
    # Cố ý chia 3 partition giống 3 partition Kafka
    raw = spark.createDataFrame([(m,) for m in messages], "raw_value string").repartition(3)
    batch = classify_messages(raw)

    storage.write_batch(batch, 7)

    part_files = list((tmp_path / "processed/accepted").rglob("part-*.csv"))
    assert len(part_files) == 1
