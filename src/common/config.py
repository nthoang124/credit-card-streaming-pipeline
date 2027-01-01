"""Cấu hình đọc từ biến môi trường (.env khi chạy trên host)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

try:
    from dotenv import load_dotenv

    load_dotenv(Path(__file__).resolve().parents[2] / ".env")
except ImportError:  # pragma: no cover - Spark executor có thể không có dotenv
    pass


def _env(name: str, default: str | None = None) -> str | None:
    value = os.getenv(name)
    return value if value not in (None, "") else default


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str = _env("KAFKA_BOOTSTRAP", "localhost:29092")
    kafka_topic: str = _env("KAFKA_TOPIC", "credit_card.transactions.v1")

    csv_path: str = _env("CSV_PATH", "data/samples/transactions_sample.csv")
    run_id: str | None = _env("RUN_ID")
    producer_min_delay_s: float = float(_env("PRODUCER_MIN_DELAY_S", "1"))
    producer_max_delay_s: float = float(_env("PRODUCER_MAX_DELAY_S", "5"))
    producer_max_rows: int | None = int(v) if (v := _env("PRODUCER_MAX_ROWS")) else None

    hdfs_url: str = _env("HDFS_URL", "hdfs://localhost:8020")
    webhdfs_url: str = _env("WEBHDFS_URL", "http://localhost:9870")
    hdfs_user: str = _env("HDFS_USER", "root")
    hdfs_base_path: str = _env("HDFS_BASE_PATH", "/credit_card")

    fx_api_url: str = _env(
        "FX_API_URL",
        "https://portal.vietcombank.com.vn/Usercontrols/TVPortal.TyGia/pXML.aspx",
    )
    fx_scrape_url: str = _env(
        "FX_SCRAPE_URL", "https://www.vietcombank.com.vn/vi-VN/KHCN/Cong-cu-tien-ich/Ty-gia"
    )
    fx_timeout_s: float = float(_env("FX_TIMEOUT_S", "10"))
    fx_retries: int = int(_env("FX_RETRIES", "3"))

    # Spark Structured Streaming micro-batch trigger (Seminar 2 - giảm small files trên HDFS).
    # Đặt rỗng hoặc "0 seconds" khi cần demo phản hồi tức thì.
    spark_trigger_interval: str | None = _env("SPARK_TRIGGER_INTERVAL")

    # Cảnh báo thời gian thực (tùy chọn, tắt mặc định nếu để trống; luôn fail-open).
    zalo_bot_token: str | None = _env("ZALO_BOT_TOKEN")
    zalo_chat_id: str | None = _env("ZALO_CHAT_ID")
    zalo_bot_api_base: str = _env("ZALO_BOT_API_BASE", "https://bot-api.zaloplatforms.com")
    alert_webhook_url: str | None = _env("ALERT_WEBHOOK_URL")
    alert_timeout_s: float = float(_env("ALERT_TIMEOUT_S", "3"))

    timezone: str = _env("APP_TIMEZONE", "Asia/Ho_Chi_Minh")

    def hdfs_path(self, *parts: str) -> str:
        """Đường dẫn tuyệt đối dưới HDFS_BASE_PATH, ví dụ hdfs_path('processed', 'accepted')."""
        return "/".join([self.hdfs_base_path.rstrip("/"), *parts])


settings = Settings()
