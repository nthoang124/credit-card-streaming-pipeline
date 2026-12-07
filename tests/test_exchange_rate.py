from __future__ import annotations

import io
import json
from datetime import datetime
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import pytest
import requests
from hdfs import HdfsError

from common.config import Settings
from common.schemas import FX_RATE_COLUMNS
from exchange_rate import api, service
from exchange_rate.models import FxRate, parse_vnd_number

SAMPLE_VCB_XML = """\ufeff<!--For reference only. Only one request every 5 minutes!-->
<ExrateList>
  <DateTime>12/7/2026 8:04:42 AM</DateTime>
  <Exrate CurrencyCode="EUR" Buy="27,516.95" Transfer="27,794.90" Sell="28,968.00" />
  <Exrate CurrencyCode="JPY" CurrencyName="YEN" Buy="-" Transfer="157.88" Sell="167.06" />
  <Exrate CurrencyCode="USD" CurrencyName="US DOLLAR "
          Buy="25,870.00" Transfer="25,900.00" Sell="26,280.00" />
  <Source>Joint Stock Commercial Bank for Foreign Trade of Vietnam - Vietcombank</Source>
</ExrateList>
"""


class FakeResponse:
    def __init__(self, content: bytes, status_code: int = 200) -> None:
        self.content = content
        self.status_code = status_code

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")


class FakeHdfsClient:
    """Mô phỏng InsecureClient trên bộ nhớ cho unit test."""

    def __init__(self, *, fail_rename_with_race: FxRate | None = None) -> None:
        self.files: dict[str, str] = {}
        self.writes = 0
        self.fail_rename_with_race = fail_rename_with_race

    def status(self, path: str, strict: bool = True) -> dict[str, Any] | None:
        if path in self.files:
            return {"type": "FILE", "length": len(self.files[path])}
        if strict:
            raise HdfsError(f"File not found: {path}")
        return None

    def read(self, path: str, encoding: str = "utf-8") -> io.StringIO:
        if path not in self.files:
            raise HdfsError(f"File not found: {path}")
        return io.StringIO(self.files[path])

    def write(
        self,
        path: str,
        data: str,
        encoding: str = "utf-8",
        overwrite: bool = False,
    ) -> None:
        if not overwrite and path in self.files:
            raise HdfsError(f"File exists: {path}")
        self.files[path] = data
        self.writes += 1

    def rename(self, src: str, dst: str) -> None:
        if self.fail_rename_with_race is not None:
            winner = service.serialize_fx_rate(self.fail_rename_with_race)
            self.files[dst] = json.dumps(winner, ensure_ascii=False) + "\n"
            raise HdfsError("Destination already exists")
        if dst in self.files:
            raise HdfsError(f"Destination exists: {dst}")
        self.files[dst] = self.files.pop(src)

    def delete(self, path: str) -> bool:
        return self.files.pop(path, None) is not None


def test_parse_vnd_number_valid_and_invalid() -> None:
    assert parse_vnd_number("25,900.00") == Decimal("25900.00")
    assert parse_vnd_number(" 25450 ") == Decimal("25450")

    for bad in ("-", "", "1e4", "25_000", "NaN", "Infinity"):
        with pytest.raises(ValueError):
            parse_vnd_number(bad)

    with pytest.raises(ValueError, match="> 0"):
        FxRate(
            fx_date="2026-12-07",
            rate=Decimal("0"),
            retrieval_method="api",
            fetched_at="2026-12-07T08:15:00+07:00",
            source_reference="https://example.com",
        )


def test_parse_vcb_xml_extracts_usd_buy_transfer() -> None:
    tz = ZoneInfo("Asia/Ho_Chi_Minh")
    fx = api.parse_vcb_xml(
        SAMPLE_VCB_XML,
        fx_date="2026-12-07",
        fetched_at="2026-12-07T08:15:00+07:00",
        source_reference="https://portal.vietcombank.com.vn/pXML.aspx",
        tz=tz,
    )

    assert fx.fx_date == "2026-12-07"
    assert fx.rate == Decimal("25900.00")
    assert fx.rate_type == "buy_transfer"
    assert fx.base_currency == "USD"
    assert fx.quote_currency == "VND"
    assert fx.source == "vietcombank"
    assert fx.retrieval_method == "api"
    assert fx.source_published_at == "2026-12-07T08:04:42+07:00"


@pytest.mark.parametrize(
    ("xml_payload", "err_match"),
    [
        ("", "rỗng"),
        ("<broken", "không hợp lệ"),
        ("<html></html>", "ExrateList"),
        ("<ExrateList><Exrate CurrencyCode='EUR' Transfer='27,000'/></ExrateList>", "USD"),
        ("<ExrateList><Exrate CurrencyCode='USD' Transfer='-'/></ExrateList>", "Transfer"),
        ("<ExrateList><Exrate CurrencyCode='USD' Transfer='0'/></ExrateList>", "không hợp lệ"),
    ],
)
def test_parse_vcb_xml_rejects_bad_payloads(xml_payload: str, err_match: str) -> None:
    tz = ZoneInfo("Asia/Ho_Chi_Minh")
    with pytest.raises(ValueError, match=err_match):
        api.parse_vcb_xml(
            xml_payload,
            fx_date="2026-12-07",
            fetched_at="2026-12-07T08:15:00+07:00",
            source_reference="https://example.com",
            tz=tz,
        )


def test_api_fetch_retries_then_succeeds() -> None:
    calls = 0
    sleeps: list[float] = []

    def _flaky_get(*args: Any, **kwargs: Any) -> FakeResponse:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise requests.Timeout("timed out")
        return FakeResponse(SAMPLE_VCB_XML.encode("utf-8"))

    cfg = Settings(fx_api_url="https://vcb.test/xml", fx_retries=3, fx_timeout_s=5.0)
    now = datetime(2026, 12, 7, 8, 15, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))

    fx = api.fetch("2026-12-07", now, cfg=cfg, http_get=_flaky_get, sleep_fn=sleeps.append)
    assert calls == 3
    assert sleeps == [1.0, 2.0]
    assert fx.rate == Decimal("25900.00")


def test_service_get_or_fetch_writes_once_and_preserves_immutability() -> None:
    hdfs = FakeHdfsClient()
    cfg = Settings(hdfs_base_path="/credit_card")
    fixed_now = datetime(2026, 12, 7, 8, 20, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
    api_calls = 0

    def _mock_api(fx_date: str, now: datetime) -> FxRate:
        nonlocal api_calls
        api_calls += 1
        return FxRate(
            fx_date=fx_date,
            rate=Decimal("25900.00") if api_calls == 1 else Decimal("99999.00"),
            retrieval_method="api",
            fetched_at=now.isoformat(timespec="seconds"),
            source_reference="https://vcb.test/xml",
            source_published_at="2026-12-07T08:04:42+07:00",
        )

    first = service.get_or_fetch(
        cfg=cfg,
        hdfs_client=hdfs,
        api_fetcher=_mock_api,
        now_fn=lambda _tz: fixed_now,
    )
    target = "/credit_card/reference/fx_rates/fx_date=2026-12-07/rate.json"

    assert api_calls == 1
    assert list(first.keys()) == FX_RATE_COLUMNS
    assert first["rate"] == "25900.00"
    assert target in hdfs.files
    # Phải là đúng 1 dòng JSON (JSON Lines) để Spark read.json() đọc được không cần multiLine
    raw_lines = hdfs.files[target].splitlines()
    assert len(raw_lines) == 1
    assert json.loads(raw_lines[0]) == first

    # Gọi lần 2 cùng ngày: KHÔNG gọi lại API, KHÔNG ghi đè rate cũ
    second = service.get_or_fetch(
        cfg=cfg,
        hdfs_client=hdfs,
        api_fetcher=_mock_api,
        now_fn=lambda _tz: fixed_now,
    )
    assert api_calls == 1
    assert second == first


def test_service_falls_back_to_scraper_when_api_fails() -> None:
    hdfs = FakeHdfsClient()
    fixed_now = datetime(2026, 12, 7, 9, 0, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))

    def _fail_api(_d: str, _n: datetime) -> FxRate:
        raise RuntimeError("API down")

    def _ok_scraper(fx_date: str, now: datetime) -> FxRate:
        return FxRate(
            fx_date=fx_date,
            rate=Decimal("25910.00"),
            retrieval_method="scraping",
            fetched_at=now.isoformat(timespec="seconds"),
            source_reference="https://vcb.test/web",
        )

    saved = service.get_or_fetch(
        "2026-12-07",
        hdfs_client=hdfs,
        api_fetcher=_fail_api,
        scraper_fetcher=_ok_scraper,
        now_fn=lambda _tz: fixed_now,
    )
    assert saved["retrieval_method"] == "scraping"
    assert saved["rate"] == "25910.00"


def test_service_handles_concurrent_rename_race_without_overwriting() -> None:
    winner_rate = FxRate(
        fx_date="2026-12-07",
        rate=Decimal("25880.00"),
        retrieval_method="api",
        fetched_at="2026-12-07T08:00:01+07:00",
        source_reference="https://vcb.test/xml",
    )
    hdfs = FakeHdfsClient(fail_rename_with_race=winner_rate)
    fixed_now = datetime(2026, 12, 7, 8, 0, 2, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))

    loser_result = service.get_or_fetch(
        "2026-12-07",
        hdfs_client=hdfs,
        api_fetcher=lambda d, n: FxRate(
            fx_date=d,
            rate=Decimal("25999.00"),
            retrieval_method="api",
            fetched_at=n.isoformat(timespec="seconds"),
            source_reference="https://vcb.test/xml",
        ),
        now_fn=lambda _tz: fixed_now,
    )
    assert loser_result["rate"] == "25880.00"
    assert len(hdfs.files) == 1
