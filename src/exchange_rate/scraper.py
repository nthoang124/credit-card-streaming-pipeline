"""Nguồn dự phòng: scraping trang tỷ giá Vietcombank. (Chủ trì: B)

TODO cho B:
  1. Mở FX_SCRAPE_URL, xác định trang render sẵn HTML hay gọi JSON nội bộ
     (DevTools → Network). Nếu trang gọi JSON, parse JSON đó vẫn tính là scraping.
  2. Lấy dòng USD, cột "Mua chuyển khoản".
  3. Trả về FxRate(retrieval_method="scraping").
"""

from __future__ import annotations

from datetime import datetime

from .models import FxRate


def fetch(fx_date: str, now: datetime) -> FxRate:
    raise NotImplementedError("scraper Vietcombank chưa được viết")
