from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from common.config import Settings
from common.schemas import EVENT_FIELDS, SOURCE_COLUMNS
from producer.main import (
    build_event,
    compute_source_file_id,
    make_event_id,
    run_producer,
)


class DummyKafkaProducer:
    def __init__(self, conf: dict[str, Any]) -> None:
        self.conf = conf
        self.messages: list[tuple[str, bytes, bytes]] = []

    def produce(
        self,
        topic: str,
        key: bytes,
        value: bytes,
        on_delivery: Any = None,
    ) -> None:
        self.messages.append((topic, key, value))

    def poll(self, timeout: float) -> int:
        return 0

    def flush(self, timeout: float = 15.0) -> int:
        return 0


def test_sample_row_1_matches_data_contract() -> None:
    root_dir = Path(__file__).resolve().parents[1]
    sample_path = root_dir / "data" / "samples" / "transactions_sample.csv"
    source_file_id = compute_source_file_id(sample_path)
    assert source_file_id == "b8919c67ab24ebae"

    row_1 = [
        "0", "0", "2002", "9", "1", "06:21", "$134.09", "Swipe Transaction",
        "3527213246127876953", "La Verne", "CA", "91750.0", "5300", "", "No",
    ]
    fixed_now = datetime(2026, 12, 1, 12, 24, 20, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
    run_id = "run_20261201_052420_54627d"

    event = build_event(
        row_1,
        run_id=run_id,
        source_file_id=source_file_id,
        source_row_number=1,
        read_time=fixed_now,
    )

    assert list(event.keys()) == list(EVENT_FIELDS.keys())
    assert event["schema_version"] == 1
    assert event["event_id"] == make_event_id(run_id, source_file_id, 1)
    assert len(event["event_id"]) == 24
    assert event["read_at"] == "2026-12-01T12:24:20+07:00"
    assert event["fx_date"] == "2026-12-01"
    assert event["transaction_date"] == "2002-09-01"
    assert event["transaction_time"] == "06:21:00"
    assert event["amount_usd"] == "134.09"
    assert event["zip"] == "91750"
    assert event["errors"] is None
    assert event["is_fraud"] is False


def test_run_producer_sends_invalid_business_values_and_skips_bad_columns(tmp_path: Path) -> None:
    csv_file = tmp_path / "tx.csv"
    rows = [
        ",".join(SOURCE_COLUMNS),
        # Dòng 1: hoàn tiền âm + ZIP có số 0 đầu
        "0,1,2020,2,29,08:05,$-99.00,Swipe,-727612092139916043,Boston,MA,02110.0,5541,,No",
        # Dòng 2: sai số cột -> bị bỏ qua, không gửi Kafka
        "bad,row,missing,cols",
        # Dòng 3: ngày không tồn tại (2002-02-30), tiền sai ($abc), is_fraud lạ (Maybe) -> VẪN GỬI
        "0,2,2002,2,30,25:99,$abc,Online Transaction,-9092677072201095172,ONLINE,,,4900,,Maybe",
    ]
    csv_file.write_text("\n".join(rows) + "\n", encoding="utf-8")

    created_producers: list[DummyKafkaProducer] = []
    delays: list[float] = []
    fixed_now = datetime(2026, 12, 3, 11, 0, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))

    def _factory(conf: dict[str, Any]) -> DummyKafkaProducer:
        p = DummyKafkaProducer(conf)
        created_producers.append(p)
        return p

    cfg = Settings(
        kafka_bootstrap="kafka:9092",
        kafka_topic="credit_card.transactions.v1",
        csv_path=str(csv_file),
        run_id="run_test_b2",
        producer_min_delay_s=1.0,
        producer_max_delay_s=5.0,
    )

    stats = run_producer(
        cfg,
        producer_factory=_factory,
        sleep_fn=delays.append,
        now_fn=lambda _tz: fixed_now,
    )

    assert stats.rows_read == 3
    assert stats.events_sent == 2
    assert stats.rows_skipped == 1
    assert len(delays) == 1
    assert 1.0 <= delays[0] <= 5.0

    sent = created_producers[0].messages
    assert len(sent) == 2

    _, key1, val1 = sent[0]
    ev1 = json.loads(val1.decode("utf-8"))
    assert key1 == b"0_1"
    assert ev1["source_row_number"] == 1
    assert ev1["amount_usd"] == "-99.00"
    assert ev1["zip"] == "02110"

    _, key2, val2 = sent[1]
    ev2 = json.loads(val2.decode("utf-8"))
    assert key2 == b"0_2"
    assert ev2["source_row_number"] == 3
    assert ev2["transaction_date"] == "2002-02-30"
    assert ev2["transaction_time"] == "25:99:00"
    assert ev2["amount_usd"] == "$abc"
    assert ev2["merchant_state"] is None
    assert ev2["zip"] is None
    assert ev2["is_fraud"] is None


def test_run_producer_stops_on_invalid_header(tmp_path: Path) -> None:
    csv_file = tmp_path / "bad_header.csv"
    csv_file.write_text("User,Card\n0,0\n", encoding="utf-8")

    created: list[DummyKafkaProducer] = []
    cfg = Settings(csv_path=str(csv_file), run_id="run_bad_header")

    def _factory(conf: dict[str, Any]) -> DummyKafkaProducer:
        p = DummyKafkaProducer(conf)
        created.append(p)
        return p

    with pytest.raises(ValueError, match="Header CSV không khớp"):
        run_producer(cfg, producer_factory=_factory)

    assert created == []
