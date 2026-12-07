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
    main,
    make_event_id,
    normalize_amount,
    run_producer,
    validate_run_id,
)

FIXED_NOW = datetime(2026, 12, 3, 11, 0, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
GOOD_ROW = "0,1,2020,2,29,08:05,$10.00,Swipe,-727612092139916043,Boston,MA,02110.0,5541,,No"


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
    # Giá trị ví dụ trong DATA_CONTRACT.md mục 3.2: đổi công thức event_id thì phải sửa cả tài liệu
    assert event["event_id"] == "962c86b03e0fdbe7e082c9f8"
    assert event["event_id"] == make_event_id(run_id, source_file_id, 1)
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


def _write_csv(path: Path, data_rows: list[str], *, bom: bool = False) -> Path:
    text = "\n".join([",".join(SOURCE_COLUMNS), *data_rows]) + "\n"
    path.write_text(("﻿" if bom else "") + text, encoding="utf-8")
    return path


def _cfg(csv_file: Path, **overrides: Any) -> Settings:
    base: dict[str, Any] = {
        "csv_path": str(csv_file),
        "run_id": "run_test",
        "producer_min_delay_s": 0.0,
        "producer_max_delay_s": 0.0,
    }
    base.update(overrides)
    return Settings(**base)


def _run(cfg: Settings, factory: Any = DummyKafkaProducer, sleep_fn: Any = None):
    return run_producer(
        cfg,
        producer_factory=factory,
        sleep_fn=sleep_fn or (lambda _s: None),
        now_fn=lambda _tz: FIXED_NOW,
    )


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("$134.09", "134.09"),
        ("$1,234.5", "1234.50"),
        ("$-99.00", "-99.00"),
        ("-$5", "-5.00"),
        ("$0", "0.00"),
        ("", None),
        # Không chuẩn hóa được -> gửi nguyên văn để Spark gán INVALID_AMOUNT
        ("$abc", "$abc"),
        ("$1e3", "$1e3"),
        ("$1_000", "$1_000"),
        ("NaN", "NaN"),
        ("$", "$"),
    ],
)
def test_normalize_amount(raw: str, expected: str | None) -> None:
    assert normalize_amount(raw) == expected


def test_run_producer_accepts_utf8_bom_header(tmp_path: Path) -> None:
    csv_file = _write_csv(tmp_path / "bom.csv", [GOOD_ROW], bom=True)
    stats = _run(_cfg(csv_file))
    assert stats.events_sent == 1


def test_run_producer_logs_blank_row_as_skipped(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    csv_file = _write_csv(tmp_path / "blank.csv", [GOOD_ROW, "", GOOD_ROW])
    stats = _run(_cfg(csv_file))
    assert (stats.rows_read, stats.events_sent, stats.rows_skipped) == (3, 2, 1)
    assert "dòng trống" in caplog.text
    assert "row=2" in caplog.text


def test_run_producer_respects_max_rows(tmp_path: Path) -> None:
    csv_file = _write_csv(tmp_path / "many.csv", [GOOD_ROW] * 5)
    stats = _run(_cfg(csv_file, producer_max_rows=2))
    assert stats.events_sent == 2
    assert stats.rows_read == 2


def test_run_producer_rejects_min_delay_above_max(tmp_path: Path) -> None:
    csv_file = _write_csv(tmp_path / "tx.csv", [GOOD_ROW])
    with pytest.raises(ValueError, match="PRODUCER_MIN_DELAY_S"):
        _run(_cfg(csv_file, producer_min_delay_s=5.0, producer_max_delay_s=1.0))


def test_run_producer_retries_produce_on_buffer_error(tmp_path: Path) -> None:
    class FullOnceProducer(DummyKafkaProducer):
        def __init__(self, conf: dict[str, Any]) -> None:
            super().__init__(conf)
            self.polls = 0
            self.full = True

        def produce(self, topic: str, key: bytes, value: bytes, on_delivery: Any = None) -> None:
            if self.full:
                self.full = False
                raise BufferError("queue full")
            super().produce(topic, key, value, on_delivery)

        def poll(self, timeout: float) -> int:
            self.polls += 1
            return 0

    created: list[FullOnceProducer] = []

    def factory(conf: dict[str, Any]) -> FullOnceProducer:
        created.append(FullOnceProducer(conf))
        return created[0]

    csv_file = _write_csv(tmp_path / "tx.csv", [GOOD_ROW])
    stats = _run(_cfg(csv_file), factory=factory)
    assert stats.events_sent == 1
    assert len(created[0].messages) == 1


def test_run_producer_raises_when_delivery_fails(tmp_path: Path) -> None:
    class FakeMsg:
        def topic(self) -> str:
            return "credit_card.transactions.v1"

        def key(self) -> bytes:
            return b"0_1"

    class FailingProducer(DummyKafkaProducer):
        def produce(self, topic: str, key: bytes, value: bytes, on_delivery: Any = None) -> None:
            super().produce(topic, key, value, on_delivery)
            on_delivery("broker down", FakeMsg())

    csv_file = _write_csv(tmp_path / "tx.csv", [GOOD_ROW])
    with pytest.raises(RuntimeError, match="1 message gửi lỗi"):
        _run(_cfg(csv_file), factory=FailingProducer)


def test_run_producer_marks_interrupted_on_ctrl_c(tmp_path: Path) -> None:
    def interrupt(_s: float) -> None:
        raise KeyboardInterrupt

    csv_file = _write_csv(tmp_path / "tx.csv", [GOOD_ROW, GOOD_ROW, GOOD_ROW])
    cfg = _cfg(csv_file, producer_min_delay_s=1.0, producer_max_delay_s=1.0)
    stats = _run(cfg, sleep_fn=interrupt)
    assert stats.interrupted is True
    assert stats.events_sent == 1


def test_retry_preserves_event_id_read_at_and_fx_date(tmp_path: Path) -> None:
    """Khi gửi lỗi tạm thời rồi thành công ở lần thử lại, event_id/read_at/fx_date không đổi."""

    class FakeMsg:
        def topic(self) -> str:
            return "credit_card.transactions.v1"

        def key(self) -> bytes:
            return b"0_1"

    class FlakyProducer(DummyKafkaProducer):
        def __init__(self, conf: dict[str, Any]) -> None:
            super().__init__(conf)
            self.attempts: list[dict[str, Any]] = []

        def produce(self, topic: str, key: bytes, value: bytes, on_delivery: Any = None) -> None:
            self.attempts.append(json.loads(value.decode("utf-8")))
            if len(self.attempts) < 3:
                on_delivery("temporary network glitch", FakeMsg())
                return
            super().produce(topic, key, value, on_delivery)

    created: list[FlakyProducer] = []
    retry_sleeps: list[float] = []
    # Đồng hồ tăng qua cả nửa đêm trong lúc retry -> bản tin gửi lại vẫn phải giữ giờ đọc ban đầu
    ticks = iter(
        [
            datetime(2026, 12, 7, 23, 59, 58, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh")),
            datetime(2026, 12, 7, 23, 59, 59, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh")),
            datetime(2026, 12, 8, 0, 0, 5, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh")),
        ]
    )

    def _factory(conf: dict[str, Any]) -> FlakyProducer:
        p = FlakyProducer(conf)
        created.append(p)
        return p

    csv_file = _write_csv(tmp_path / "tx.csv", [GOOD_ROW])
    stats = run_producer(
        _cfg(csv_file, run_id="run_b5_retry"),
        max_retries=3,
        producer_factory=_factory,
        sleep_fn=lambda _s: None,
        retry_sleep_fn=retry_sleeps.append,
        now_fn=lambda _tz: next(ticks),
    )

    assert stats.events_sent == 1
    assert retry_sleeps == [0.5, 1.0]
    attempts = created[0].attempts
    assert len(attempts) == 3
    assert attempts[0]["event_id"] == attempts[1]["event_id"] == attempts[2]["event_id"]
    assert attempts[0]["read_at"] == attempts[1]["read_at"] == attempts[2]["read_at"]
    assert attempts[0]["fx_date"] == "2026-12-07"
    assert attempts[2]["fx_date"] == "2026-12-07"


def test_audit_log_records_bad_column_rows_and_summary(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    csv_file = _write_csv(
        tmp_path / "mixed.csv",
        [
            GOOD_ROW,
            "only,three,cols",
            f"{GOOD_ROW},extra_col",
            "",
            GOOD_ROW,
        ],
    )
    log_dir = tmp_path / "logs"
    stats = run_producer(
        _cfg(csv_file, run_id="run_b5_audit"),
        log_dir=log_dir,
        producer_factory=DummyKafkaProducer,
        sleep_fn=lambda _s: None,
        now_fn=lambda _tz: FIXED_NOW,
    )

    assert (stats.rows_read, stats.events_sent, stats.rows_skipped) == (5, 2, 3)
    assert stats.rows_read == stats.events_sent + stats.rows_skipped
    assert "row=2" in caplog.text and "nhận 3, cần 15" in caplog.text
    assert "row=3" in caplog.text and "nhận 16, cần 15" in caplog.text
    assert "row=4" in caplog.text and "dòng trống" in caplog.text

    log_path = log_dir / "producer_run_b5_audit.jsonl"
    assert log_path.is_file()
    entries = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines()]
    skipped = [e for e in entries if e["type"] == "skipped_row"]
    assert [(e["source_row_number"], e["got_cols"]) for e in skipped] == [(2, 3), (3, 16), (4, 0)]
    summary = next(e for e in entries if e["type"] == "run_summary")
    assert summary["rows_read"] == 5
    assert summary["events_sent"] == 2
    assert summary["rows_skipped"] == 3


@pytest.mark.parametrize("bad_run_id", ["", "   ", "run/with/slash", "run with space", "../bad"])
def test_validate_run_id_rejects_unsafe_values(bad_run_id: str) -> None:
    with pytest.raises(ValueError, match="RUN_ID không hợp lệ"):
        validate_run_id(bad_run_id)


def test_cli_main_supports_run_id_and_writes_log_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    csv_file = _write_csv(tmp_path / "cli.csv", [GOOD_ROW, "bad,cols"])
    log_dir = tmp_path / "logs"
    monkeypatch.setattr("producer.main.Producer", DummyKafkaProducer)

    exit_code = main(
        [
            "--csv-path",
            str(csv_file),
            "--run-id",
            "run_cli_custom_01",
            "--log-dir",
            str(log_dir),
        ]
    )
    assert exit_code == 0
    assert (log_dir / "producer_run_cli_custom_01.jsonl").is_file()
