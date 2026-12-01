from __future__ import annotations

from dataclasses import asdict, dataclass
from decimal import Decimal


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
        if self.rate <= 0:
            raise ValueError(f"Tỷ giá phải > 0: {self.rate}")

    def to_dict(self) -> dict:
        d = asdict(self)
        d["rate"] = str(self.rate)
        return d


def parse_vnd_number(raw: str) -> Decimal:
    """'25,123.00' -> Decimal('25123.00')."""
    return Decimal(raw.strip().replace(",", ""))
