"""Ca kiểm thử B6 (phía Producer và dịch vụ tỷ giá):

1. Phiên Producer chạy qua mốc 00:00 (Asia/Ho_Chi_Minh) tự đổi fx_date sang ngày mới.
2. Khi cả API và scraping tỷ giá đều lỗi ở ngày mới, get_or_fetch() báo lỗi rõ ràng,
   không tạo file rate.json rỗng/hỏng và giữ nguyên bản ghi tỷ giá ngày cũ trên HDFS.
"""

from __future__ import annotations

import io
import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest
import requests
from hdfs import HdfsError

from common.config import Settings
from common.schemas import SOURCE_COLUMNS
from exchange_rate import api, scraper, service
from exchange_rate.models import FxRate
from producer.main import run_producer


class _RecordingProducer:
    def __init__(self, conf: dict[str, Any]) -> None:
        self.conf = conf
        self.events: list[dict[str, Any]] = []

    def produce(
        self,
        topic: str,
        key: bytes,
        value: bytes,
        on_delivery: Any = None,
    ) -> None:
        self.events.append(json.loads(value.decode("utf-8")))

    def poll(self, timeout: float) -> int:
        return 0

    def flush(self, timeout: float = 15.0) -> int:
        return 0


class _MemoryHdfs:
    def __init__(self, initial: dict[str, str] | None = None) -> None:
        self.files: dict[str, str] = dict(initial or {})

    def status(self, path: str, strict: bool = True) -> dict[str, Any] | None:
        if path in self.files:
            return {"type": "FILE", "length": len(self.files[path])}
        if strict:
            raise HdfsError(f"Not found: {path}")
        return None

    def read(self, path: str, encoding: str = "utf-8") -> io.StringIO:
        return io.StringIO(self.files[path])

    def write(
        self,
        path: str,
        data: str,
        encoding: str = "utf-8",
        overwrite: bool = False,
    ) -> None:
        self.files[path] = data

    def rename(self, src: str, dst: str) -> None:
        self.files[dst] = self.files.pop(src)

    def delete(self, path: str) -> bool:
        return self.files.pop(path, None) is not None


def test_b6_producer_switches_fx_date_across_midnight(tmp_path: Path) -> None:
    csv_file = tmp_path / "midnight.csv"
    rows = [
        ",".join(SOURCE_COLUMNS),
        "0,0,2002,9,1,06:21,$10.00,Swipe,100,La Verne,CA,91750.0,5300,,No",
        "0,0,2002,9,1,06:42,$20.00,Swipe,100,La Verne,CA,91750.0,5300,,No",
        "0,0,2002,9,2,06:22,$30.00,Swipe,100,La Verne,CA,91750.0,5300,,No",
        "0,0,2002,9,2,17:45,$40.00,Swipe,100,La Verne,CA,91750.0,5300,,No",
    ]
    csv_file.write_text("\n".join(rows) + "\n", encoding="utf-8")

    tz = ZoneInfo("Asia/Ho_Chi_Minh")
    # Các mốc giờ lần lượt: started_at, dòng 1, dòng 2 (trước 00:00), dòng 3, dòng 4 (sau 00:00)
    clock = iter(
        [
            datetime(2026, 12, 14, 23, 59, 55, tzinfo=tz),
            datetime(2026, 12, 14, 23, 59, 57, tzinfo=tz),
            datetime(2026, 12, 14, 23, 59, 59, tzinfo=tz),
            datetime(2026, 12, 15, 0, 0, 2, tzinfo=tz),
            datetime(2026, 12, 15, 0, 0, 5, tzinfo=tz),
            datetime(2026, 12, 15, 0, 0, 6, tzinfo=tz),
        ]
    )

    recorded: list[_RecordingProducer] = []

    def _factory(conf: dict[str, Any]) -> _RecordingProducer:
        p = _RecordingProducer(conf)
        recorded.append(p)
        return p

    cfg = Settings(
        csv_path=str(csv_file),
        run_id="run_b6_midnight",
        producer_min_delay_s=1.0,
        producer_max_delay_s=3.0,
    )
    stats = run_producer(
        cfg,
        producer_factory=_factory,
        sleep_fn=lambda _s: None,
        now_fn=lambda _tz: next(clock),
    )

    assert stats.events_sent == 4
    events = recorded[0].events
    assert [e["fx_date"] for e in events] == [
        "2026-12-14",
        "2026-12-14",
        "2026-12-15",
        "2026-12-15",
    ]
    assert events[1]["read_at"] == "2026-12-14T23:59:59+07:00"
    assert events[2]["read_at"] == "2026-12-15T00:00:02+07:00"
    # Ngày giao dịch lịch sử gốc không bị thay đổi theo giờ đọc
    assert [e["transaction_date"] for e in events] == [
        "2002-09-01",
        "2002-09-01",
        "2002-09-02",
        "2002-09-02",
    ]


def test_b6_both_fx_sources_fail_preserves_previous_day_rate_on_hdfs() -> None:
    prev_rate = FxRate(
        fx_date="2026-12-14",
        rate=Decimal("25900.00"),
        retrieval_method="api",
        fetched_at="2026-12-14T00:05:01+07:00",
        source_reference="https://portal.vietcombank.com.vn/Usercontrols/TVPortal.TyGia/pXML.aspx",
        source_published_at="2026-12-14T00:00:00+07:00",
    )
    prev_path = "/credit_card/reference/fx_rates/fx_date=2026-12-14/rate.json"
    next_path = "/credit_card/reference/fx_rates/fx_date=2026-12-15/rate.json"
    prev_payload = json.dumps(service.serialize_fx_rate(prev_rate), ensure_ascii=False) + "\n"
    hdfs = _MemoryHdfs({prev_path: prev_payload})

    def _always_down(*args: Any, **kwargs: Any) -> Any:
        raise requests.ConnectionError("source unreachable")

    cfg = Settings(
        fx_api_url="http://bad-api.invalid/pXML.aspx",
        fx_scrape_url="http://bad-web.invalid/Ty-gia",
        fx_retries=1,
        fx_timeout_s=2.0,
        hdfs_base_path="/credit_card",
    )
    now_day2 = datetime(2026, 12, 15, 0, 5, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))

    with pytest.raises(RuntimeError, match="từ cả API .* và scraping"):
        service.get_or_fetch(
            "2026-12-15",
            cfg=cfg,
            hdfs_client=hdfs,
            api_fetcher=lambda d, n: api.fetch(
                d, n, cfg=cfg, http_get=_always_down, sleep_fn=lambda _s: None
            ),
            scraper_fetcher=lambda d, n: scraper.fetch(
                d, n, cfg=cfg, http_get=_always_down, sleep_fn=lambda _s: None
            ),
            now_fn=lambda _tz: now_day2,
        )

    # Không sinh file rate.json rỗng/hỏng cho ngày 2026-12-15 và giữ nguyên bản ngày 2026-12-14
    assert next_path not in hdfs.files
    assert prev_path in hdfs.files
    assert hdfs.files[prev_path] == prev_payload
