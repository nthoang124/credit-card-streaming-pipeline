"""Lấy tỷ giá USD/VND mua chuyển khoản từ XML API của Vietcombank."""

from __future__ import annotations

import logging
import time
import xml.etree.ElementTree as ET
from collections.abc import Callable
from datetime import datetime
from decimal import InvalidOperation
from zoneinfo import ZoneInfo

import requests

from common.config import Settings, settings

from .models import FxRate, parse_vnd_number

logger = logging.getLogger("exchange_rate.api")

USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

_VCB_DATETIME_FORMATS = (
    "%m/%d/%Y %I:%M:%S %p",
    "%m/%d/%Y %H:%M:%S",
    "%d/%m/%Y %I:%M:%S %p",
    "%d/%m/%Y %H:%M:%S",
)


def parse_source_datetime(raw: str | None, tz: ZoneInfo) -> str | None:
    """Chuẩn hóa thẻ <DateTime> của Vietcombank sang ISO 8601 có offset."""
    if raw is None:
        return None
    text = raw.strip()
    if not text:
        return None
    for fmt in _VCB_DATETIME_FORMATS:
        try:
            parsed = datetime.strptime(text, fmt).replace(tzinfo=tz)
            return parsed.isoformat(timespec="seconds")
        except ValueError:
            continue
    return text


def parse_vcb_xml(
    xml_text: str,
    *,
    fx_date: str,
    fetched_at: str,
    source_reference: str,
    tz: ZoneInfo,
) -> FxRate:
    """Phân tích XML tỷ giá Vietcombank và trích xuất tỷ giá USD mua chuyển khoản."""
    cleaned = xml_text.lstrip("\ufeff").strip()
    if not cleaned:
        raise ValueError("Phản hồi XML từ Vietcombank rỗng")

    try:
        root = ET.fromstring(cleaned)
    except ET.ParseError as exc:
        raise ValueError(f"XML Vietcombank không hợp lệ: {exc}") from exc

    if root.tag != "ExrateList":
        raise ValueError(f"Thẻ gốc XML không phải ExrateList: {root.tag!r}")

    dt_elem = root.find("DateTime")
    source_published_at = parse_source_datetime(
        dt_elem.text if dt_elem is not None else None,
        tz,
    )

    usd_elem: ET.Element | None = None
    for elem in root.findall("Exrate"):
        code = (elem.attrib.get("CurrencyCode") or "").strip().upper()
        if code == "USD":
            usd_elem = elem
            break

    if usd_elem is None:
        raise ValueError("Không tìm thấy dòng CurrencyCode='USD' trong XML Vietcombank")

    transfer_raw = (usd_elem.attrib.get("Transfer") or "").strip()
    if not transfer_raw or transfer_raw == "-":
        raise ValueError(f"Thuộc tính Transfer của USD trống hoặc không hợp lệ: {transfer_raw!r}")

    try:
        rate = parse_vnd_number(transfer_raw)
    except InvalidOperation as exc:
        raise ValueError(f"Không đọc được số thập phân Transfer={transfer_raw!r}") from exc

    if not rate.is_finite() or rate <= 0:
        raise ValueError(f"Tỷ giá Transfer USD không hợp lệ: {rate}")

    return FxRate(
        fx_date=fx_date,
        rate=rate,
        retrieval_method="api",
        fetched_at=fetched_at,
        source_reference=source_reference,
        source_published_at=source_published_at,
    )


def fetch(
    fx_date: str,
    now: datetime,
    *,
    cfg: Settings = settings,
    http_get: Callable[..., requests.Response] = requests.get,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> FxRate:
    """Gọi XML API Vietcombank có retry và trả về bản ghi FxRate."""
    tz = ZoneInfo(cfg.timezone)
    fetched_at = now.astimezone(tz).isoformat(timespec="seconds")
    attempts = max(1, cfg.fx_retries)
    last_error: Exception | None = None

    for attempt in range(1, attempts + 1):
        try:
            response = http_get(
                cfg.fx_api_url,
                timeout=cfg.fx_timeout_s,
                headers={"User-Agent": USER_AGENT, "Accept": "application/xml, text/xml, */*"},
            )
            response.raise_for_status()
            xml_text = response.content.decode("utf-8-sig")
            return parse_vcb_xml(
                xml_text,
                fx_date=fx_date,
                fetched_at=fetched_at,
                source_reference=cfg.fx_api_url,
                tz=tz,
            )
        except (requests.RequestException, UnicodeDecodeError, ValueError) as exc:
            last_error = exc
            logger.warning(
                "Lần thử %d/%d lấy XML tỷ giá Vietcombank thất bại: %s",
                attempt,
                attempts,
                exc,
            )
            if attempt < attempts:
                sleep_fn(float(attempt))

    raise RuntimeError(
        f"Không lấy được tỷ giá từ API {cfg.fx_api_url} sau {attempts} lần thử: {last_error}"
    ) from last_error
