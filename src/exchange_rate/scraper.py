"""Nguồn dự phòng: scraping trang tỷ giá Vietcombank (Task B4).

Trang tỷ giá Vietcombank (`FX_SCRAPE_URL`) nhúng sẵn dữ liệu tỷ giá trong HTML ở hai vị trí:
  1. Thẻ ẩn `<input id="currentDataExchange" value='{...}'>` chứa JSON `Data` và `UpdatedDate`.
  2. Thẻ `<li data-code="USD" data-transfer-rate="...">` cùng dòng chữ thời điểm cập nhật.
"""

from __future__ import annotations

import json
import logging
import re
import time
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import requests
from bs4 import BeautifulSoup, Tag

from common.config import Settings, settings

from .models import FxRate, parse_vnd_number

logger = logging.getLogger("exchange_rate.scraper")

USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

_UPDATED_TEXT_RE = re.compile(
    r"cập nhật lúc\s+(\d{1,2}:\d{2})(?::(\d{2}))?\s+ngày\s+(\d{1,2}/\d{1,2}/\d{4})",
    re.IGNORECASE,
)


def _parse_rate_value(raw_rate: Any) -> Decimal:
    text = str(raw_rate or "").strip()
    if not text or text in ("-", "0", "0.0", "0.00"):
        raise ValueError(f"Tỷ giá mua chuyển khoản USD trống hoặc bằng 0: {raw_rate!r}")
    rate = parse_vnd_number(text)
    if not rate.is_finite() or rate <= 0:
        raise ValueError(f"Tỷ giá mua chuyển khoản USD không hợp lệ: {rate}")
    return rate


def _normalize_published_at(raw: str | None, tz: ZoneInfo) -> str | None:
    if raw is None or not raw.strip():
        return None
    text = raw.strip()
    try:
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=tz)
        return dt.isoformat(timespec="seconds")
    except ValueError:
        return text


def _extract_updated_text(soup: BeautifulSoup, tz: ZoneInfo) -> str | None:
    match = _UPDATED_TEXT_RE.search(soup.get_text(" ", strip=True))
    if not match:
        return None
    hh_mm, ss, dd_mm_yyyy = match.groups()
    try:
        parsed = datetime.strptime(f"{dd_mm_yyyy} {hh_mm}:{ss or '00'}", "%d/%m/%Y %H:%M:%S")
        return parsed.replace(tzinfo=tz).isoformat(timespec="seconds")
    except ValueError:
        return None


def _parse_hidden_exchange_json(raw_json: str, tz: ZoneInfo) -> tuple[Decimal, str | None]:
    try:
        obj = json.loads(raw_json)
    except json.JSONDecodeError as exc:
        raise ValueError(f"JSON trong #currentDataExchange không hợp lệ: {exc}") from exc

    items = obj.get("Data") if isinstance(obj, dict) else None
    if not isinstance(items, list):
        raise ValueError("JSON trong #currentDataExchange thiếu mảng Data")

    for item in items:
        if isinstance(item, dict) and str(item.get("currencyCode") or "").strip().upper() == "USD":
            rate = _parse_rate_value(item.get("transfer"))
            published = _normalize_published_at(
                str(obj["UpdatedDate"]) if obj.get("UpdatedDate") else None,
                tz,
            )
            return rate, published

    raise ValueError("Không có dòng currencyCode='USD' trong #currentDataExchange")


def parse_vcb_html(
    html_text: str,
    *,
    fx_date: str,
    fetched_at: str,
    source_reference: str,
    tz: ZoneInfo,
) -> FxRate:
    """Bóc tách tỷ giá USD mua chuyển khoản từ HTML trang Vietcombank."""
    cleaned = html_text.lstrip("\ufeff").strip()
    if not cleaned:
        raise ValueError("Nội dung HTML trang tỷ giá Vietcombank rỗng")

    soup = BeautifulSoup(cleaned, "lxml")

    # 1. Chính: thẻ ẩn <input id="currentDataExchange" value='{...}'> trong HTML gốc
    hidden_input = soup.find("input", attrs={"id": "currentDataExchange"})
    if isinstance(hidden_input, Tag):
        raw_val = str(hidden_input.attrs.get("value") or "").strip()
        if raw_val:
            rate, published_at = _parse_hidden_exchange_json(raw_val, tz)
            return FxRate(
                fx_date=fx_date,
                rate=rate,
                retrieval_method="scraping",
                fetched_at=fetched_at,
                source_reference=source_reference,
                source_published_at=published_at,
            )

    # 2. Dự phòng trên cùng trang: thẻ <li data-code="USD" data-transfer-rate="...">
    for elem in soup.find_all(attrs={"data-code": True}):
        if not isinstance(elem, Tag):
            continue
        if str(elem.attrs.get("data-code") or "").strip().upper() == "USD":
            if "data-transfer-rate" in elem.attrs:
                rate = _parse_rate_value(elem.attrs.get("data-transfer-rate"))
                return FxRate(
                    fx_date=fx_date,
                    rate=rate,
                    retrieval_method="scraping",
                    fetched_at=fetched_at,
                    source_reference=source_reference,
                    source_published_at=_extract_updated_text(soup, tz),
                )

    raise ValueError("Không tìm thấy tỷ giá USD mua chuyển khoản trong HTML Vietcombank")


def fetch(
    fx_date: str,
    now: datetime,
    *,
    cfg: Settings = settings,
    http_get: Callable[..., requests.Response] = requests.get,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> FxRate:
    """Tải trang tỷ giá Vietcombank có retry và trích xuất FxRate(retrieval_method='scraping')."""
    tz = ZoneInfo(cfg.timezone)
    fetched_at = now.astimezone(tz).isoformat(timespec="seconds")
    attempts = max(1, cfg.fx_retries)
    last_error: Exception | None = None

    for attempt in range(1, attempts + 1):
        try:
            response = http_get(
                cfg.fx_scrape_url,
                timeout=cfg.fx_timeout_s,
                headers={
                    "User-Agent": USER_AGENT,
                    "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
                },
            )
            response.raise_for_status()
            html_text = response.content.decode("utf-8-sig")
            return parse_vcb_html(
                html_text,
                fx_date=fx_date,
                fetched_at=fetched_at,
                source_reference=cfg.fx_scrape_url,
                tz=tz,
            )
        except (requests.RequestException, UnicodeDecodeError, ValueError) as exc:
            last_error = exc
            logger.warning(
                "Lần thử %d/%d scraping tỷ giá Vietcombank thất bại: %s",
                attempt,
                attempts,
                exc,
            )
            if attempt < attempts:
                sleep_fn(float(attempt))

    raise RuntimeError(
        f"Không scraping được tỷ giá từ {cfg.fx_scrape_url} sau {attempts} lần thử: {last_error}"
    ) from last_error
