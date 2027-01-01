"""Tiện ích cài đặt và kiểm thử nhanh Zalo Bot cảnh báo cho buổi vấn đáp.

Ví dụ:
    # Bước 1: Nhắn 1 tin bất kỳ cho Zalo Bot của bạn rồi chạy lệnh lấy chat_id
    python scripts/zalo_alert_tool.py --get-chat-id

    # Bước 2: Sau khi thêm ZALO_BOT_TOKEN và ZALO_CHAT_ID vào .env, test bắn cảnh báo thật
    python scripts/zalo_alert_tool.py --test-fraud
    python scripts/zalo_alert_tool.py --test-circuit-breaker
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
    notify_reconciliation_blocked,
)
from common.config import settings  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Lấy ZALO_CHAT_ID qua getUpdates và gửi thử cảnh báo Zalo Bot."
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
        help="Gửi thử 1 tin nhắn cảnh báo giao dịch gian lận lên Zalo.",
    )
    parser.add_argument(
        "--test-circuit-breaker",
        action="store_true",
        help="Gửi thử 1 tin nhắn cảnh báo Circuit Breaker chặn publish lên Zalo.",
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

    sent_any = False
    if args.test_fraud or not args.test_circuit_breaker:
        ok = notify_fraud_batch(
            [
                {
                    "event_id": "demo_fraud_001",
                    "run_id": "run_demo_zalo_live",
                    "user_id": "0",
                    "card_id": "0",
                    "amount_usd": "124.59",
                    "use_chip": "Online Transaction",
                    "merchant_name": "-727612092139916043",
                    "transaction_date": "2015-11-12",
                    "transaction_time": "15:35:00",
                }
            ],
            batch_id=1,
            cfg=cfg,
        )
        print(f"Gửi cảnh báo Fraud lên Zalo: {'THÀNH CÔNG' if ok else 'THẤT BẠI'}")
        sent_any = sent_any or ok

    if args.test_circuit_breaker:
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
        print(f"Gửi cảnh báo Circuit Breaker lên Zalo: {'THÀNH CÔNG' if ok else 'THẤT BẠI'}")
        sent_any = sent_any or ok

    return 0 if sent_any else 1


if __name__ == "__main__":
    raise SystemExit(main())
