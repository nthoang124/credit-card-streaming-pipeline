import csv
import json
from dataclasses import replace

import pytest

from common.schemas import ACCEPTED_COLUMNS, FRAUD_COLUMNS, REJECTED_COLUMNS
from streaming import storage
from streaming.classification import classify_messages
from test_streaming_classification import BASE_EVENT


def test_writes_all_outputs_and_retries_partial_batch(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(
        storage, "settings", replace(storage.settings, hdfs_base_path=str(tmp_path))
    )
    rates = tmp_path / "reference/fx_rates/fx_date=2026-12-04"
    rates.mkdir(parents=True)
    (rates / "rate.json").write_text(json.dumps({
        "fx_date": "2026-12-04", "rate": "25000",
        "base_currency": "USD", "quote_currency": "VND",
        "source": "vietcombank", "rate_type": "buy_transfer",
    }), encoding="utf-8")
    messages = [
        json.dumps(BASE_EVENT | {"event_id": "accepted", "amount_usd": "-5.00"}),
        json.dumps(BASE_EVENT | {"event_id": "fraud", "is_fraud": True}),
        json.dumps(BASE_EVENT | {"event_id": "rejected", "errors": "Bad PIN,Technical Glitch"}),
        '{"broken":',
    ]
    batch = classify_messages(spark.createDataFrame([(m,) for m in messages], "raw_value string"))
    publish = storage.publish_csv
    calls = []

    def interrupt(frame, path, columns):
        calls.append(path)
        if len(calls) == 2:
            raise RuntimeError("Simulated interruption")
        publish(frame, path, columns)

    monkeypatch.setattr(storage, "publish_csv", interrupt)
    with pytest.raises(RuntimeError, match="Simulated interruption"):
        storage.write_batch(batch, 42)
    monkeypatch.setattr(storage, "publish_csv", publish)
    storage.write_batch(batch, 42)
    original_files = {p: p.read_bytes() for p in tmp_path.rglob("part-*.csv")}
    storage.write_batch(batch, 42)
    assert original_files == {p: p.read_bytes() for p in tmp_path.rglob("part-*.csv")}

    results = {}
    for directory, columns in [
        ("processed/accepted", ACCEPTED_COLUMNS),
        ("audit/fraud", FRAUD_COLUMNS),
        ("audit/rejected", REJECTED_COLUMNS),
    ]:
        rows = []
        for part in (tmp_path / directory).rglob("part-*.csv"):
            with part.open(encoding="utf-8", newline="") as source:
                reader = csv.DictReader(source)
                assert reader.fieldnames == columns
                rows.extend(reader)
        results[directory] = rows
    assert results["processed/accepted"][0]["amount_vnd"] == "-125000"
    assert results["processed/accepted"][0]["transaction_date_display"] == "28/02/2002"
    assert len(results["processed/accepted"]) == len(results["audit/fraud"]) == 1
    assert len(results["audit/rejected"]) == 2
    rejected = next(r for r in results["audit/rejected"] if r["event_id"] == "rejected")
    assert rejected["reason_code"] == "SOURCE_ERROR"
    assert rejected["errors"] == "Bad PIN,Technical Glitch"
