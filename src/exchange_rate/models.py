from __future__ import annotations

import re
from dataclasses import asdict, dataclass
from decimal import Decimal

_PLAIN_DECIMAL_RE = re.compile(r"[+-]?\d+(?:\.\d+)?")


@dataclass(frozen=True)
class FxRate:
    """Bản ghi tỷ giá theo hợp đồng mục 7."""

    fx_date: str                    # YYYY-MM-DD
    rate: Decimal                   # VND cho 1 USD
    retrieval_method: str           # "api" | "scraping"
    fetched_at: str                 # ISO 8601
    source_reference: str
    source_published_at: str | None = None
    base_currency: str = "USD"
    quote_currency: str = "VND"
    rate_type: str = "buy_transfer"
    source: str = "vietcombank"

    def __post_init__(self):
        if not self.rate.is_finite() or self.rate <= 0:
            raise ValueError(f"Tỷ giá phải hữu hạn và > 0: {self.rate}")

    def to_dict(self) -> dict:
        d = asdict(self)
        d["rate"] = format(self.rate, "f")
        return d


def parse_vnd_number(raw: str) -> Decimal:
    """'25,123.00' -> Decimal('25123.00'). Chặn dạng 1e4, 1_000, NaN."""
    cleaned = raw.strip().replace(",", "")
    if not _PLAIN_DECIMAL_RE.fullmatch(cleaned):
        raise ValueError(f"Số tiền VND không hợp lệ: {raw!r}")
    return Decimal(cleaned)
