"""Dịch vụ điều phối lấy tỷ giá USD/VND và lưu bất biến lên HDFS (Task B3).

    docker compose run --rm tools python -m exchange_rate.service   # hoặc: make fx
"""

from __future__ import annotations

import json
import logging
import sys
import uuid
from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from zoneinfo import ZoneInfo

from hdfs import HdfsError, InsecureClient

from common.alerts import notify_fx_scraping_fallback
from common.config import Settings, settings
from common.schemas import FX_RATE_COLUMNS

from . import api, scraper
from .models import FxRate

logger = logging.getLogger("exchange_rate.service")


def fx_rate_hdfs_path(fx_date: str, cfg: Settings = settings) -> str:
    """Đường dẫn file rate.json trên HDFS cho một ngày áp dụng."""
    date.fromisoformat(fx_date)
    return cfg.hdfs_path("reference", "fx_rates", f"fx_date={fx_date}", "rate.json")


def serialize_fx_rate(fx_rate: FxRate) -> dict[str, Any]:
    """Chuyển FxRate thành dict theo đúng thứ tự cột FX_RATE_COLUMNS."""
    raw = fx_rate.to_dict()
    return {col: raw[col] for col in FX_RATE_COLUMNS}


def _read_existing_rate(client: Any, path: str, expected_fx_date: str) -> dict[str, Any]:
    with client.read(path, encoding="utf-8") as reader:
        content = reader.read()
    record = json.loads(content)
    if not isinstance(record, dict):
        raise ValueError(f"Nội dung {path} không phải JSON object")
    missing = [col for col in FX_RATE_COLUMNS if col not in record]
    if missing:
        raise ValueError(f"Bản ghi tỷ giá {path} thiếu trường: {missing}")
    if record["fx_date"] != expected_fx_date:
        raise ValueError(
            f"fx_date trong {path} ({record['fx_date']!r}) khác ngày yêu cầu ({expected_fx_date!r})"
        )
    try:
        rate_val = Decimal(str(record["rate"]))
    except InvalidOperation as exc:
        raise ValueError(f"Trường rate trong {path} không hợp lệ: {record['rate']!r}") from exc
    if not rate_val.is_finite() or rate_val <= 0:
        raise ValueError(f"Trường rate trong {path} phải > 0: {rate_val}")
    return {col: record[col] for col in FX_RATE_COLUMNS}


def _write_rate_immutable(
    client: Any,
    target_path: str,
    record: dict[str, Any],
) -> dict[str, Any]:
    """Ghi 1 dòng JSON lên HDFS qua file tạm và đổi tên nguyên tử, không ghi đè bản cũ."""
    parent_dir = target_path.rsplit("/", 1)[0]
    tmp_path = f"{parent_dir}/._rate.{uuid.uuid4().hex[:12]}.tmp"
    # Spark read.json() mặc định đọc từng dòng (JSON Lines), nên xuất 1 dòng duy nhất.
    payload = json.dumps(record, ensure_ascii=False) + "\n"

    client.write(tmp_path, data=payload, encoding="utf-8", overwrite=True)
    try:
        client.rename(tmp_path, target_path)
    except HdfsError:
        client.delete(tmp_path)
        if client.status(target_path, strict=False) is not None:
            logger.info("Phát hiện tiến trình khác vừa ghi %s, dùng bản đã có.", target_path)
            return _read_existing_rate(client, target_path, str(record["fx_date"]))
        raise
    except Exception:
        client.delete(tmp_path)
        raise

    return record


def get_or_fetch(
    fx_date: str | None = None,
    *,
    cfg: Settings = settings,
    hdfs_client: Any | None = None,
    api_fetcher: Callable[[str, datetime], FxRate] | None = None,
    scraper_fetcher: Callable[[str, datetime], FxRate] | None = None,
    now_fn: Callable[[ZoneInfo], datetime] = datetime.now,
) -> dict[str, Any]:
    """Lấy tỷ giá của ngày từ HDFS; nếu chưa có thì gọi API (dự phòng scraping) và lưu lại.

    Hàm này được gọi trực tiếp từ DAG Airflow `fx_rate_daily` và lệnh CLI `make fx`.
    """
    tz = ZoneInfo(cfg.timezone)
    now = now_fn(tz)
    target_date = fx_date if fx_date is not None else now.date().isoformat()
    target_path = fx_rate_hdfs_path(target_date, cfg)

    client = hdfs_client or InsecureClient(cfg.webhdfs_url, user=cfg.hdfs_user)
    if client.status(target_path, strict=False) is not None:
        existing = _read_existing_rate(client, target_path, target_date)
        logger.info(
            "Đã có tỷ giá cho fx_date=%s trên HDFS (%s=%s), giữ nguyên không ghi đè.",
            target_date,
            target_path,
            existing["rate"],
        )
        return existing

    fetch_api = api_fetcher or (lambda d, t: api.fetch(d, t, cfg=cfg))
    fetch_scraper = scraper_fetcher or (lambda d, t: scraper.fetch(d, t, cfg=cfg))
    fallback_api_error: str | None = None
    try:
        fx_rate = fetch_api(target_date, now)
    except Exception as api_exc:  # noqa: BLE001
        fallback_api_error = str(api_exc)
        logger.warning(
            "Lấy tỷ giá qua API thất bại (%s), chuyển sang scraping dự phòng...",
            api_exc,
        )
        try:
            fx_rate = fetch_scraper(target_date, now)
        except Exception as scrape_exc:  # noqa: BLE001
            raise RuntimeError(
                f"Không lấy được tỷ giá cho {target_date} từ cả API ({api_exc}) "
                f"và scraping ({scrape_exc})"
            ) from scrape_exc

    record = serialize_fx_rate(fx_rate)
    saved = _write_rate_immutable(client, target_path, record)
    if fallback_api_error is not None:
        notify_fx_scraping_fallback(saved, api_error=fallback_api_error, cfg=cfg)
    logger.info(
        "Đã lưu tỷ giá fx_date=%s: rate=%s method=%s path=%s",
        saved["fx_date"],
        saved["rate"],
        saved["retrieval_method"],
        target_path,
    )
    return saved


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    try:
        record = get_or_fetch()
        print(json.dumps(record, ensure_ascii=False))
    except KeyboardInterrupt:
        logger.info("Dừng lấy tỷ giá do nhận Ctrl+C.")
        return 130
    except Exception as exc:  # noqa: BLE001
        logger.error("Lấy tỷ giá thất bại: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
