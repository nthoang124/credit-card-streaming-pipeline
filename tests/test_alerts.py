"""Unit test cho mô-đun cảnh báo thời gian thực (Zalo Bot & Webhook)."""

from __future__ import annotations

import json
from dataclasses import replace

from common.alerts import (
    fetch_zalo_chat_id,
    is_alerting_enabled,
    notify_fraud_batch,
    notify_fx_scraping_fallback,
    notify_reconciliation_blocked,
    notify_snapshot_published,
    notify_snapshot_rolled_back,
    send_alert,
)
from common.config import settings


class _FakeResponse:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self) -> bytes:
        return b'{"ok": true}'


def _base_disabled_cfg():
    return replace(
        settings,
        zalo_bot_token=None,
        zalo_chat_id=None,
        zalo_bot_api_base="https://bot-api.zaloplatforms.com",
        alert_webhook_url=None,
        alert_timeout_s=2.0,
    )


def test_disabled_by_default_makes_no_network_calls():
    cfg = _base_disabled_cfg()
    calls = []

    def fake_open(req, timeout=0):
        calls.append((req, timeout))
        return _FakeResponse()

    assert is_alerting_enabled(cfg) is False
    assert send_alert("Test", "Body", cfg=cfg, urlopen_fn=fake_open) is False
    assert (
        notify_fraud_batch([{"event_id": "E1"}], batch_id=1, cfg=cfg, urlopen_fn=fake_open)
        is False
    )
    assert (
        notify_reconciliation_blocked(
            {"snapshot_id": "S1", "run_id": "R1"},
            failed_invariants=["two_way_id_match_kafka_hdfs"],
            cfg=cfg,
            urlopen_fn=fake_open,
        )
        is False
    )
    assert calls == []


def test_discord_webhook_single_fraud_alert_embed():
    cfg = replace(_base_disabled_cfg(), alert_webhook_url="https://discord.com/api/webhooks/123/abc")
    sent = []

    def fake_open(req, timeout=0):
        sent.append((req.full_url, json.loads(req.data.decode("utf-8")), timeout))
        return _FakeResponse()

    ok = notify_fraud_batch(
        [
            {
                "event_id": "F1",
                "run_id": "run_live_1",
                "user_id": "0",
                "card_id": "0",
                "amount_usd": "124.59",
                "use_chip": "Online Transaction",
                "merchant_name": "-727612092139916043",
                "transaction_date": "2015-11-12",
                "transaction_time": "15:35:00",
            }
        ],
        batch_id=7,
        cfg=cfg,
        urlopen_fn=fake_open,
    )
    assert ok is True
    assert len(sent) == 1
    url, payload, timeout = sent[0]
    assert url == "https://discord.com/api/webhooks/123/abc"
    assert timeout == 2.0
    embed = payload["embeds"][0]
    assert embed["color"] == 0xDC2626
    assert "[FRAUD]" in embed["title"]
    assert "Câu 10" in embed["description"]
    field_map = {f["name"]: f["value"] for f in embed["fields"]}
    assert field_map["Số tiền (USD)"] == "124.59 USD"
    assert field_map["Thẻ bị ảnh hưởng"] == "user=0 / card=0"


def test_multi_fraud_batch_summarizes_top_3_anti_spam():
    cfg = replace(_base_disabled_cfg(), alert_webhook_url="https://hooks.slack.com/services/T/B/X")
    sent = []

    def fake_open(req, timeout=0):
        sent.append(json.loads(req.data.decode("utf-8")))
        return _FakeResponse()

    rows = [
        {"card_id": "0", "user_id": "0", "amount_usd": "10.00", "use_chip": "Swipe"},
        {"card_id": "0", "user_id": "0", "amount_usd": "250.50", "use_chip": "Online"},
        {"card_id": "3", "user_id": "0", "amount_usd": "99.00", "use_chip": "Online"},
        {"card_id": "0", "user_id": "0", "amount_usd": "175.00", "use_chip": "Online"},
    ]
    ok = notify_fraud_batch(rows, batch_id=12, total_count=27, cfg=cfg, urlopen_fn=fake_open)
    assert ok is True
    assert len(sent) == 1
    payload = sent[0]
    assert "27 giao dịch" in payload["title"]
    assert payload["fields"]["Số vụ gian lận"] == "27"
    assert payload["fields"]["Kênh trực tuyến"] == "3/4 mẫu"
    assert "250.50 USD" in payload["body"]
    assert "175.00 USD" in payload["body"]
    assert "99.00 USD" in payload["body"]
    assert "10.00 USD" not in payload["body"]  # chỉ giữ Top 3


def test_zalo_circuit_breaker_alert_payload():
    cfg = replace(
        _base_disabled_cfg(),
        zalo_bot_token="12345:SECRET",
        zalo_chat_id="6ede9afa66b88fe6d6a9",
    )
    sent = []

    def fake_open(req, timeout=0):
        sent.append((req.full_url, json.loads(req.data.decode("utf-8"))))
        return _FakeResponse()

    audit = {
        "snapshot_id": "20261231_150000",
        "run_id": "run_chaos_idswap",
        "counts": {"missing_in_hdfs": 1, "extra_in_hdfs": 1},
        "sums": {"kafka_valid_amount_usd": "100.00", "hdfs_valid_amount_usd": "100.00"},
    }
    ok = notify_reconciliation_blocked(
        audit,
        failed_invariants=["two_way_id_match_kafka_hdfs"],
        cfg=cfg,
        urlopen_fn=fake_open,
    )
    assert ok is True
    assert len(sent) == 1
    url, payload = sent[0]
    assert url == "https://bot-api.zaloplatforms.com/bot12345:SECRET/sendMessage"
    assert payload["chat_id"] == "6ede9afa66b88fe6d6a9"
    assert "🛑 [CRITICAL]" in payload["text"]
    assert "two_way_id_match_kafka_hdfs" in payload["text"]
    assert "missing=1 / extra=1" in payload["text"]


def test_fail_open_never_raises_on_network_error():
    cfg = replace(_base_disabled_cfg(), alert_webhook_url="https://discord.com/api/webhooks/1/x")

    def broken_open(req, timeout=0):
        raise TimeoutError("simulated network outage")

    assert send_alert("Title", "Body", cfg=cfg, urlopen_fn=broken_open) is False


def test_zalo_bot_send_fraud_alert_and_truncates_2000_chars():
    cfg = replace(
        _base_disabled_cfg(),
        zalo_bot_token="123456:ZALO_TOKEN",
        zalo_chat_id="6ede9afa66b88fe6d6a9",
    )
    sent = []

    def fake_open(req, timeout=0):
        sent.append((req.full_url, json.loads(req.data.decode("utf-8")), timeout))
        return _FakeResponse()

    assert is_alerting_enabled(cfg) is True
    ok = notify_fraud_batch(
        [
            {
                "event_id": "ZF1",
                "run_id": "run_zalo_demo",
                "user_id": "0",
                "card_id": "0",
                "amount_usd": "124.59",
                "use_chip": "Online Transaction",
                "merchant_name": "-727612092139916043",
                "transaction_date": "2015-11-12",
                "transaction_time": "15:35:00",
            }
        ],
        batch_id=3,
        cfg=cfg,
        urlopen_fn=fake_open,
    )
    assert ok is True
    assert len(sent) == 1
    url, payload, timeout = sent[0]
    assert url == "https://bot-api.zaloplatforms.com/bot123456:ZALO_TOKEN/sendMessage"
    assert payload["chat_id"] == "6ede9afa66b88fe6d6a9"
    assert "🚨 [FRAUD]" in payload["text"]
    assert "124.59 USD" in payload["text"]
    assert timeout == 2.0

    # Kiểm tra cắt gọn đúng giới hạn 2000 ký tự của Zalo Bot API
    assert send_alert("Long", "A" * 2500, cfg=cfg, urlopen_fn=fake_open) is True
    assert len(sent[1][1]["text"]) == 2000
    assert sent[1][1]["text"].endswith("…")


def test_zalo_bot_api_ok_false_is_fail_open():
    class _ErrResp(_FakeResponse):
        def read(self) -> bytes:
            return b'{"ok": false, "error_code": 400, "description": "Bad chat_id"}'

    cfg = replace(_base_disabled_cfg(), zalo_bot_token="tok", zalo_chat_id="bad")
    ok = send_alert("Test", "Body", cfg=cfg, urlopen_fn=lambda req, timeout=0: _ErrResp())
    assert ok is False


def test_fetch_zalo_chat_id_parses_get_updates():
    sample = {
        "ok": True,
        "result": {
            "event_name": "message.text.received",
            "message": {
                "from": {"id": "u123", "display_name": "Nguyen Van B"},
                "chat": {"id": "6ede9afa66b88fe6d6a9", "chat_type": "PRIVATE"},
                "text": "hello bot",
            },
        },
    }

    class _UpdResp(_FakeResponse):
        def read(self) -> bytes:
            return json.dumps(sample).encode("utf-8")

    captured = []

    def fake_open(req, timeout=0):
        captured.append((req.full_url, json.loads(req.data.decode("utf-8")), timeout))
        return _UpdResp()

    info = fetch_zalo_chat_id("tok_abc", timeout_s=15, urlopen_fn=fake_open)
    assert info == {
        "chat_id": "6ede9afa66b88fe6d6a9",
        "chat_type": "PRIVATE",
        "display_name": "Nguyen Van B",
        "text": "hello bot",
    }
    assert captured[0][0] == "https://bot-api.zaloplatforms.com/bottok_abc/getUpdates"
    assert captured[0][1] == {"timeout": 15}


def test_zalo_warning_fx_fallback_and_info_publish_rollback():
    cfg = replace(
        _base_disabled_cfg(),
        zalo_bot_token="tok_4levels",
        zalo_chat_id="chat_xyz",
    )
    sent = []

    def fake_open(req, timeout=0):
        sent.append(json.loads(req.data.decode("utf-8")))
        return _FakeResponse()

    assert (
        notify_fx_scraping_fallback(
            {"fx_date": "2027-01-01", "rate": "25820.00", "retrieval_method": "scraping"},
            api_error="TimeoutError: API down",
            cfg=cfg,
            urlopen_fn=fake_open,
        )
        is True
    )
    assert (
        notify_snapshot_published(
            {
                "snapshot_id": "20261231_164440",
                "run_id": "run_full",
                "row_count": 19362,
                "total_amount_vnd": "40163170427",
                "checksum_sha256": "abcdef0123456789abcdef0123456789",
            },
            cfg=cfg,
            urlopen_fn=fake_open,
        )
        is True
    )
    assert (
        notify_snapshot_rolled_back(
            {
                "from_snapshot_id": "20261231_164440",
                "to_snapshot_id": "20261230_215235",
                "row_count": 19362,
                "total_amount_vnd": "40163170427",
                "reason": "Test rollback",
            },
            cfg=cfg,
            urlopen_fn=fake_open,
        )
        is True
    )

    assert len(sent) == 3
    assert "⚠️ [WARNING]" in sent[0]["text"]
    assert "25820.00 VND/USD" in sent[0]["text"]
    assert "ℹ️ [INFO]" in sent[1]["text"]
    assert "20261231_164440" in sent[1]["text"]
    assert "abcdef0123456789…" in sent[1]["text"]
    assert "ℹ️ [INFO]" in sent[2]["text"]
    assert "20261230_215235" in sent[2]["text"]
