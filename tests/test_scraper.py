from __future__ import annotations

import html
import json
from datetime import datetime
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import pytest
import requests

from common.config import Settings
from exchange_rate import scraper, service
from test_exchange_rate import FakeHdfsClient, FakeResponse


def _make_hidden_input_html(transfer_rate: str = "25900.00") -> str:
    embedded = json.dumps(
        {
            "Count": 2,
            "Date": "2026-12-07T00:00:00",
            "UpdatedDate": "2026-12-07T07:58:55+07:00",
            "Data": [
                {
                    "currencyName": "EURO",
                    "currencyCode": "EUR",
                    "cash": "27516.95",
                    "transfer": "27794.90",
                    "sell": "28968.00",
                },
                {
                    "currencyName": "US DOLLAR",
                    "currencyCode": "USD",
                    "cash": "25870.00",
                    "transfer": transfer_rate,
                    "sell": "26280.00",
                },
            ],
        }
    )
    escaped = html.escape(embedded, quote=True)
    return f"""<!DOCTYPE html>
<html>
<body>
  <input type="hidden" id="currentDataExchange" value="{escaped}" />
</body>
</html>
"""


SAMPLE_DATA_ATTR_HTML = """<!DOCTYPE html>
<html>
<body>
  <div>Tỷ giá được cập nhật lúc 07:58 ngày 07/12/2026</div>
  <input type="hidden" id="currentDataExchange" value="" />
  <ul>
    <li class="dropdown-options__item active"
        data-code="USD"
        data-cash-rate="25870.00"
        data-transfer-rate="25905.00"
        data-sell-rate="26280.00">USD</li>
  </ul>
</body>
</html>
"""


def test_scraper_parses_hidden_current_data_exchange() -> None:
    tz = ZoneInfo("Asia/Ho_Chi_Minh")
    fx = scraper.parse_vcb_html(
        _make_hidden_input_html("25900.00"),
        fx_date="2026-12-07",
        fetched_at="2026-12-07T09:20:00+07:00",
        source_reference="https://www.vietcombank.com.vn/Ty-gia",
        tz=tz,
    )
    assert fx.rate == Decimal("25900.00")
    assert fx.retrieval_method == "scraping"
    assert fx.rate_type == "buy_transfer"
    assert fx.source_published_at == "2026-12-07T07:58:55+07:00"


def test_scraper_falls_back_to_dom_data_attributes_when_hidden_empty() -> None:
    tz = ZoneInfo("Asia/Ho_Chi_Minh")
    fx = scraper.parse_vcb_html(
        SAMPLE_DATA_ATTR_HTML,
        fx_date="2026-12-07",
        fetched_at="2026-12-07T09:20:00+07:00",
        source_reference="https://www.vietcombank.com.vn/Ty-gia",
        tz=tz,
    )
    assert fx.rate == Decimal("25905.00")
    assert fx.retrieval_method == "scraping"
    assert fx.source_published_at == "2026-12-07T07:58:00+07:00"


@pytest.mark.parametrize(
    ("body", "err_match"),
    [
        ("", "rỗng"),
        ("<html><body>Không có dữ liệu</body></html>", "Không tìm thấy"),
        (_make_hidden_input_html("0.00"), "trống hoặc bằng 0"),
        (_make_hidden_input_html("-"), "trống hoặc bằng 0"),
    ],
)
def test_scraper_rejects_invalid_html_or_rate(body: str, err_match: str) -> None:
    tz = ZoneInfo("Asia/Ho_Chi_Minh")
    with pytest.raises(ValueError, match=err_match):
        scraper.parse_vcb_html(
            body,
            fx_date="2026-12-07",
            fetched_at="2026-12-07T09:20:00+07:00",
            source_reference="https://www.vietcombank.com.vn/Ty-gia",
            tz=tz,
        )


def test_scraper_fetch_retries_and_integrates_with_service() -> None:
    calls: list[str] = []
    sleeps: list[float] = []
    scrape_attempts = 0

    def _fake_http_get(url: str, **kwargs: Any) -> FakeResponse:
        nonlocal scrape_attempts
        calls.append(url)
        if "bad-api" in url:
            raise requests.ConnectionError("API unreachable")
        scrape_attempts += 1
        if scrape_attempts == 1:
            raise requests.Timeout("first scrape timeout")
        return FakeResponse(_make_hidden_input_html("25900.00").encode("utf-8"))

    cfg = Settings(
        fx_api_url="https://bad-api.invalid/pXML.aspx",
        fx_scrape_url="https://www.vietcombank.com.vn/Ty-gia",
        fx_retries=2,
        fx_timeout_s=3.0,
    )
    hdfs = FakeHdfsClient()
    now = datetime(2026, 12, 7, 9, 25, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))

    saved = service.get_or_fetch(
        "2026-12-07",
        cfg=cfg,
        hdfs_client=hdfs,
        api_fetcher=lambda d, n: service.api.fetch(
            d, n, cfg=cfg, http_get=_fake_http_get, sleep_fn=sleeps.append
        ),
        scraper_fetcher=lambda d, n: scraper.fetch(
            d, n, cfg=cfg, http_get=_fake_http_get, sleep_fn=sleeps.append
        ),
        now_fn=lambda _tz: now,
    )

    assert saved["retrieval_method"] == "scraping"
    assert saved["rate"] == "25900.00"
    assert saved["source_reference"] == "https://www.vietcombank.com.vn/Ty-gia"
    assert calls.count("https://bad-api.invalid/pXML.aspx") == 2
    assert calls.count("https://www.vietcombank.com.vn/Ty-gia") == 2
