"""Tiện ích cài đặt và kiểm thử nhanh 4 mức cảnh báo Zalo Bot cho buổi vấn đáp.

Ví dụ:
    # Lấy chat_id sau khi nhắn 1 tin bất kỳ cho Bot
    python scripts/zalo_alert_tool.py --get-chat-id

    # Bắn thử trọn bộ 4 mức: FRAUD (🚨), CRITICAL (🛑), WARNING (⚠️), INFO (ℹ️)
    python scripts/zalo_alert_tool.py --test-all
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import replace
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from common.alerts import (  # noqa: E402
    fetch_zalo_chat_id,
    notify_fraud_batch,
    notify_fx_scraping_fallback,
    notify_reconciliation_blocked,
    notify_snapshot_published,
    notify_snapshot_rolled_back,
)
from common.config import settings  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Lấy ZALO_CHAT_ID qua getUpdates và gửi thử 4 mức cảnh báo Zalo Bot."
    )
    parser.add_argument(
        "--token",
        default=None,
        help="Ghi đè ZALO_BOT_TOKEN (mặc định đọc từ biến môi trường / .env).",
    )
    parser.add_argument(
        "--chat-id",
        default=None,
        help="Ghi đè ZALO_CHAT_ID (mặc định đọc từ biến môi trường / .env).",
    )
    parser.add_argument(
        "--get-chat-id",
        action="store_true",
        help="Lắng nghe tin nhắn gửi tới Bot (timeout 25s) để lấy ZALO_CHAT_ID.",
    )
    parser.add_argument(
        "--test-fraud",
        action="store_true",
        help="Gửi thử cảnh báo [FRAUD] giao dịch gian lận.",
    )
    parser.add_argument(
        "--test-circuit-breaker",
        action="store_true",
        help="Gửi thử cảnh báo [CRITICAL] Circuit Breaker chặn publish.",
    )
    parser.add_argument(
        "--test-fx-fallback",
        action="store_true",
        help="Gửi thử cảnh báo [WARNING] tỷ giá VCB chuyển Web Scraping dự phòng.",
    )
    parser.add_argument(
        "--test-publish",
        action="store_true",
        help="Gửi thử thông báo [INFO] Airflow công bố Snapshot mới.",
    )
    parser.add_argument(
        "--test-rollback",
        action="store_true",
        help="Gửi thử thông báo [INFO] Rollback bản dự phòng .prev.",
    )
    parser.add_argument(
        "--test-all",
        action="store_true",
        help="Gửi thử đủ cả 4 mức (FRAUD, CRITICAL, WARNING, INFO).",
    )
    args = parser.parse_args(argv)

    token = (args.token or settings.zalo_bot_token or "").strip()
    chat_id = (args.chat_id or settings.zalo_chat_id or "").strip()
    if not token:
        print(
            "[THIẾU TOKEN] Vui lòng đặt ZALO_BOT_TOKEN trong .env hoặc truyền --token.",
            file=sys.stderr,
        )
        return 1

    if args.get_chat_id:
        print("Đang gọi Zalo Bot getUpdates (chờ tối đa 25 giây)...")
        print("-> Hãy mở Zalo và nhắn 1 tin bất kỳ (VD: 'hello') vào Bot của bạn ngay bây giờ!")
        try:
            info = fetch_zalo_chat_id(token, timeout_s=25)
        except Exception as exc:
            print(f"[LỖI getUpdates] {exc}", file=sys.stderr)
            return 1
        if not info:
            print("Chưa nhận được tin nhắn nào trong 25s. Thử nhắn cho Bot rồi chạy lại lệnh này.")
            return 1
        print("\n=== ĐÃ LẤY ĐƯỢC ZALO_CHAT_ID ===")
        print(f"Người gửi  : {info['display_name']} ({info['chat_type']})")
        print(f"Nội dung   : {info['text']}")
        print(f"ZALO_CHAT_ID={info['chat_id']}")
        print("\nDán 2 dòng sau vào file .env ở gốc repo:")
        print(f"ZALO_BOT_TOKEN={token}")
        print(f"ZALO_CHAT_ID={info['chat_id']}")
        return 0

    if not chat_id:
        print(
            "[THIẾU CHAT_ID] Chưa có ZALO_CHAT_ID. Chạy --get-chat-id trước hoặc truyền --chat-id.",
            file=sys.stderr,
        )
        return 1

    cfg = replace(
        settings,
        zalo_bot_token=token,
        zalo_chat_id=chat_id,
        alert_webhook_url=None,
    )

    any_flag = any(
        [
            args.test_all,
            args.test_fraud,
            args.test_circuit_breaker,
            args.test_fx_fallback,
            args.test_publish,
            args.test_rollback,
        ]
    )
    do_fraud = args.test_all or args.test_fraud or not any_flag
    do_cb = args.test_all or args.test_circuit_breaker
    do_fx = args.test_all or args.test_fx_fallback
    do_pub = args.test_all or args.test_publish
    do_rb = args.test_all or args.test_rollback

    all_ok = True
    def _status(ok_flag: bool) -> str:
        return "THÀNH CÔNG" if ok_flag else "THẤT BẠI"

    if do_fraud:
        ok = notify_fraud_batch(
            [
                {
                    "event_id": "demo_fraud_001",
                    "run_id": "run_demo_zalo_live",
                    "user_id": "0",
                    "card_id": "0",
                    "amount_usd": "287.13",
                    "use_chip": "Online Transaction",
                    "merchant_name": "-8194607650924472520",
                    "transaction_date": "2015-11-15",
                    "transaction_time": "12:55:00",
                }
            ],
            batch_id=1,
            cfg=cfg,
        )
        print(f"[FRAUD]    Cảnh báo gian lận lên Zalo        : {_status(ok)}")
        all_ok = all_ok and ok

    if do_cb:
        ok = notify_reconciliation_blocked(
            {
                "snapshot_id": "20990101_000001",
                "run_id": "run_chaos_idswap",
                "counts": {"missing_in_hdfs": 1, "extra_in_hdfs": 1},
                "sums": {
                    "kafka_valid_amount_usd": "100.00",
                    "hdfs_valid_amount_usd": "100.00",
                },
            },
            failed_invariants=["two_way_id_match_kafka_hdfs"],
            cfg=cfg,
        )
        print(f"[CRITICAL] Cảnh báo Circuit Breaker lên Zalo : {_status(ok)}")
        all_ok = all_ok and ok

    if do_fx:
        ok = notify_fx_scraping_fallback(
            {
                "fx_date": "2027-01-01",
                "rate": "25820.00",
                "retrieval_method": "scraping",
            },
            api_error="ConnectionError: http://invalid.local/pXML.aspx unreachable",
            cfg=cfg,
        )
        print(f"[WARNING]  Cảnh báo FX Fallback lên Zalo     : {_status(ok)}")
        all_ok = all_ok and ok

    if do_pub:
        demo_sha = "fd4f28c3ec1ec0654cfb80aeffbe1f19d38e1628806b2e838fb57c1d8a56da07"
        ok = notify_snapshot_published(
            {
                "snapshot_id": "20261231_164440",
                "run_id": "run_20261229_144034_full",
                "row_count": 19362,
                "total_amount_vnd": "40163170427",
                "checksum_sha256": demo_sha,
            },
            cfg=cfg,
        )
        print(f"[INFO]     Thông báo Publish Snapshot Zalo   : {_status(ok)}")
        all_ok = all_ok and ok

    if do_rb:
        ok = notify_snapshot_rolled_back(
            {
                "from_snapshot_id": "20261231_164440",
                "to_snapshot_id": "20261230_215235",
                "row_count": 19362,
                "total_amount_vnd": "40163170427",
                "reason": "Demo khôi phục bản dự phòng .prev",
            },
            cfg=cfg,
        )
        print(f"[INFO]     Thông báo Rollback lên Zalo       : {_status(ok)}")
        all_ok = all_ok and ok

    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
