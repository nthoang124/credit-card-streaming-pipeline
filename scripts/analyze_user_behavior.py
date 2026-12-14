"""Phân tích (*) câu 5 và câu 9 bàn giao cho C (Task B7).

- Câu 5: Người dùng nào có nhiều giao dịch liên tiếp trong thời gian ngắn?
- Câu 9: Có người dùng nào bị nhiều lỗi hoặc bị gắn cờ fraud nhiều hơn mức trung bình?

Hỗ trợ 2 nguồn đầu vào:
  1. Từ 3 nhánh HDFS của Spark A5 theo run_id:
       docker compose run --rm tools python scripts/analyze_user_behavior.py --run-id <run_id>
  2. Trực tiếp từ file CSV nguồn (mặc định CSV_PATH trong .env):
       docker compose run --rm tools python scripts/analyze_user_behavior.py --csv <csv_path>
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import sys
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from urllib.parse import quote

from hdfs import InsecureClient

from common.config import Settings, settings


@dataclass(frozen=True)
class TxRecord:
    user_id: str
    card_id: str
    timestamp: datetime | None
    amount_usd: Decimal | None
    merchant_name: str
    merchant_city: str
    errors: str | None
    is_fraud: bool | None
    source_order: int


@dataclass(frozen=True)
class BurstChainSample:
    entity: str
    tx_count: int
    start_time: str
    end_time: str
    duration_minutes: float
    total_amount_usd: str
    error_count: int
    fraud_count: int


@dataclass(frozen=True)
class BurstEntityStat:
    entity: str
    total_transactions: int
    burst_chains: int
    tx_in_bursts: int
    max_chain_len: int
    bursts_with_errors: int
    bursts_with_fraud: int


@dataclass(frozen=True)
class RiskEntityStat:
    entity: str
    total_transactions: int
    error_count: int
    error_rate_pct: float
    above_avg_error: bool
    fraud_count: int
    fraud_rate_pct: float
    above_avg_fraud: bool
    small_sample: bool
    top_errors: dict[str, int]


@dataclass(frozen=True)
class AnalysisB7Report:
    source: str
    total_transactions: int
    valid_fraud_label_transactions: int
    window_minutes: int
    min_chain_len: int
    min_sample_size: int
    overall_error_count: int
    overall_error_rate_pct: float
    overall_fraud_count: int
    overall_fraud_rate_pct: float
    q5_by_user: list[BurstEntityStat]
    q5_by_user_card: list[BurstEntityStat]
    q5_top_chains: list[BurstChainSample]
    q9_by_user: list[RiskEntityStat]
    q9_by_user_card: list[RiskEntityStat]


def _parse_amount(raw: str | None) -> Decimal | None:
    if not raw:
        return None
    cleaned = raw.strip().replace("$", "").replace(",", "")
    if not cleaned:
        return None
    try:
        dec = Decimal(cleaned)
    except InvalidOperation:
        return None
    return dec if dec.is_finite() else None


def _parse_iso_dt(date_str: str, time_str: str) -> datetime | None:
    d = date_str.strip()
    t = time_str.strip()
    if not d or not t:
        return None
    if len(t.split(":")) == 2:
        t = f"{t}:00"
    try:
        return datetime.fromisoformat(f"{d}T{t}")
    except ValueError:
        return None


def load_records_from_csv(csv_path: Path) -> list[TxRecord]:
    """Đọc toàn bộ giao dịch từ file CSV nguồn (định dạng SOURCE_COLUMNS)."""
    if not csv_path.is_file():
        raise FileNotFoundError(f"Không tìm thấy file CSV: {csv_path}")

    records: list[TxRecord] = []
    with csv_path.open(mode="r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        for idx, row in enumerate(reader, start=1):
            year = (row.get("Year") or "").strip()
            month = (row.get("Month") or "").strip()
            day = (row.get("Day") or "").strip()
            tx_time = (row.get("Time") or "").strip()
            ts: datetime | None = None
            if year.isdigit() and month.isdigit() and day.isdigit():
                date_iso = f"{int(year):04d}-{int(month):02d}-{int(day):02d}"
                ts = _parse_iso_dt(date_iso, tx_time)

            fraud_raw = (row.get("Is Fraud?") or "").strip()
            is_fraud = True if fraud_raw == "Yes" else False if fraud_raw == "No" else None
            err_raw = (row.get("Errors?") or "").strip()

            records.append(
                TxRecord(
                    user_id=(row.get("User") or "").strip(),
                    card_id=(row.get("Card") or "").strip(),
                    timestamp=ts,
                    amount_usd=_parse_amount(row.get("Amount")),
                    merchant_name=(row.get("Merchant Name") or "").strip(),
                    merchant_city=(row.get("Merchant City") or "").strip(),
                    errors=err_raw if err_raw else None,
                    is_fraud=is_fraud,
                    source_order=idx,
                )
            )
    return records


def _list_committed_csv(client: Any, root: str) -> list[str]:
    if client.status(root, strict=False) is None:
        return []
    files: list[str] = []
    stack = [root]
    while stack:
        cur = stack.pop()
        for name, meta in sorted(client.list(cur, status=True), key=lambda p: p[0]):
            if name.startswith(("_", ".")) or name.endswith(".staging"):
                continue
            full = f"{cur.rstrip('/')}/{name}"
            if meta.get("type") == "DIRECTORY":
                stack.append(full)
            elif meta.get("type") == "FILE" and name.endswith(".csv"):
                files.append(full)
    return sorted(files)


def load_records_from_hdfs(
    run_id: str,
    *,
    cfg: Settings = settings,
    hdfs_client: Any | None = None,
) -> list[TxRecord]:
    """Đọc hợp nhất 3 nhánh HDFS của Spark A5 (accepted + fraud + rejected) theo run_id."""
    client = hdfs_client or InsecureClient(cfg.webhdfs_url, user=cfg.hdfs_user)
    encoded_run = quote(run_id, safe="")

    branches = [
        ("accepted", ("processed", "accepted")),
        ("fraud", ("audit", "fraud")),
        ("rejected", ("audit", "rejected")),
    ]
    seen_event_ids: set[str] = set()
    records: list[TxRecord] = []
    order = 0

    for branch_name, parts in branches:
        run_dir = cfg.hdfs_path(*parts, f"run_id={encoded_run}")
        for file_path in _list_committed_csv(client, run_dir):
            with client.read(file_path, encoding="utf-8") as reader:
                text = reader.read()
            for row in csv.DictReader(io.StringIO(text)):
                ev_id = (row.get("event_id") or "").strip()
                if ev_id and ev_id in seen_event_ids:
                    continue
                if ev_id:
                    seen_event_ids.add(ev_id)

                order += 1
                err_raw = (row.get("errors") or "").strip()
                if branch_name == "fraud":
                    is_fraud: bool | None = True
                elif branch_name == "accepted":
                    is_fraud = False
                else:
                    reason = (row.get("reason_code") or "").strip()
                    is_fraud = False if reason == "SOURCE_ERROR" else None

                records.append(
                    TxRecord(
                        user_id=(row.get("user_id") or "").strip(),
                        card_id=(row.get("card_id") or "").strip(),
                        timestamp=_parse_iso_dt(
                            row.get("transaction_date") or "",
                            row.get("transaction_time") or "",
                        ),
                        amount_usd=_parse_amount(row.get("amount_usd")),
                        merchant_name=(row.get("merchant_name") or "").strip(),
                        merchant_city=(row.get("merchant_city") or "").strip(),
                        errors=err_raw if err_raw else None,
                        is_fraud=is_fraud,
                        source_order=order,
                    )
                )
    return records


def _compute_burst_stats(
    records: list[TxRecord],
    *,
    key_fn: Any,
    window_minutes: int,
    min_chain_len: int,
) -> tuple[list[BurstEntityStat], list[BurstChainSample]]:
    grouped: dict[str, list[TxRecord]] = defaultdict(list)
    for rec in records:
        if rec.timestamp is not None:
            grouped[key_fn(rec)].append(rec)

    window_seconds = window_minutes * 60
    entity_stats: list[BurstEntityStat] = []
    all_samples: list[BurstChainSample] = []

    for entity, items in sorted(grouped.items()):
        ordered = sorted(items, key=lambda r: (r.timestamp, r.source_order))  # type: ignore[arg-type]
        chains: list[list[TxRecord]] = []
        current = [ordered[0]]
        for nxt in ordered[1:]:
            assert nxt.timestamp is not None and current[-1].timestamp is not None
            gap = (nxt.timestamp - current[-1].timestamp).total_seconds()
            if gap <= window_seconds:
                current.append(nxt)
            else:
                if len(current) >= min_chain_len:
                    chains.append(current)
                current = [nxt]
        if len(current) >= min_chain_len:
            chains.append(current)

        tx_in_bursts = sum(len(c) for c in chains)
        max_len = max((len(c) for c in chains), default=0)
        with_err = sum(1 for c in chains if any(r.errors for r in c))
        with_fraud = sum(1 for c in chains if any(r.is_fraud for r in c))

        entity_stats.append(
            BurstEntityStat(
                entity=entity,
                total_transactions=len(ordered),
                burst_chains=len(chains),
                tx_in_bursts=tx_in_bursts,
                max_chain_len=max_len,
                bursts_with_errors=with_err,
                bursts_with_fraud=with_fraud,
            )
        )

        for chain in chains:
            start_ts = chain[0].timestamp
            end_ts = chain[-1].timestamp
            assert start_ts is not None and end_ts is not None
            dur_min = round((end_ts - start_ts).total_seconds() / 60.0, 2)
            total_usd = sum(
                (r.amount_usd for r in chain if r.amount_usd is not None),
                Decimal("0.00"),
            )
            all_samples.append(
                BurstChainSample(
                    entity=entity,
                    tx_count=len(chain),
                    start_time=start_ts.isoformat(timespec="seconds"),
                    end_time=end_ts.isoformat(timespec="seconds"),
                    duration_minutes=dur_min,
                    total_amount_usd=f"{total_usd:.2f}",
                    error_count=sum(1 for r in chain if r.errors),
                    fraud_count=sum(1 for r in chain if r.is_fraud),
                )
            )

    entity_stats.sort(key=lambda s: (-s.burst_chains, -s.max_chain_len, s.entity))
    all_samples.sort(key=lambda c: (-c.tx_count, c.duration_minutes, c.start_time))
    return entity_stats, all_samples


def _compute_risk_stats(
    records: list[TxRecord],
    *,
    key_fn: Any,
    overall_error_rate_pct: float,
    overall_fraud_rate_pct: float,
    min_sample_size: int,
) -> list[RiskEntityStat]:
    grouped: dict[str, list[TxRecord]] = defaultdict(list)
    for rec in records:
        grouped[key_fn(rec)].append(rec)

    stats: list[RiskEntityStat] = []
    for entity, items in sorted(grouped.items()):
        total = len(items)
        err_counter = Counter(r.errors for r in items if r.errors)
        err_count = sum(err_counter.values())
        valid_fraud_denom = sum(1 for r in items if r.is_fraud is not None)
        fraud_count = sum(1 for r in items if r.is_fraud is True)

        err_rate = round((err_count / total) * 100, 4) if total else 0.0
        fraud_rate = round((fraud_count / valid_fraud_denom) * 100, 4) if valid_fraud_denom else 0.0

        stats.append(
            RiskEntityStat(
                entity=entity,
                total_transactions=total,
                error_count=err_count,
                error_rate_pct=err_rate,
                above_avg_error=err_rate > overall_error_rate_pct,
                fraud_count=fraud_count,
                fraud_rate_pct=fraud_rate,
                above_avg_fraud=fraud_rate > overall_fraud_rate_pct,
                small_sample=total < min_sample_size,
                top_errors=dict(err_counter.most_common(3)),
            )
        )

    stats.sort(key=lambda s: (-s.fraud_rate_pct, -s.error_rate_pct, s.entity))
    return stats


def analyze_records(
    records: list[TxRecord],
    *,
    source: str,
    window_minutes: int = 10,
    min_chain_len: int = 3,
    min_sample_size: int = 100,
) -> AnalysisB7Report:
    """Chạy đầy đủ phân tích câu 5 và câu 9 trên tập bản ghi giao dịch."""
    total = len(records)
    valid_fraud_denom = sum(1 for r in records if r.is_fraud is not None)
    overall_err = sum(1 for r in records if r.errors)
    overall_fraud = sum(1 for r in records if r.is_fraud is True)

    overall_err_pct = round((overall_err / total) * 100, 4) if total else 0.0
    overall_fraud_pct = (
        round((overall_fraud / valid_fraud_denom) * 100, 4) if valid_fraud_denom else 0.0
    )

    q5_user, _ = _compute_burst_stats(
        records,
        key_fn=lambda r: f"user={r.user_id}",
        window_minutes=window_minutes,
        min_chain_len=min_chain_len,
    )
    q5_card, card_samples = _compute_burst_stats(
        records,
        key_fn=lambda r: f"user={r.user_id},card={r.card_id}",
        window_minutes=window_minutes,
        min_chain_len=min_chain_len,
    )

    q9_user = _compute_risk_stats(
        records,
        key_fn=lambda r: f"user={r.user_id}",
        overall_error_rate_pct=overall_err_pct,
        overall_fraud_rate_pct=overall_fraud_pct,
        min_sample_size=min_sample_size,
    )
    q9_card = _compute_risk_stats(
        records,
        key_fn=lambda r: f"user={r.user_id},card={r.card_id}",
        overall_error_rate_pct=overall_err_pct,
        overall_fraud_rate_pct=overall_fraud_pct,
        min_sample_size=min_sample_size,
    )

    return AnalysisB7Report(
        source=source,
        total_transactions=total,
        valid_fraud_label_transactions=valid_fraud_denom,
        window_minutes=window_minutes,
        min_chain_len=min_chain_len,
        min_sample_size=min_sample_size,
        overall_error_count=overall_err,
        overall_error_rate_pct=overall_err_pct,
        overall_fraud_count=overall_fraud,
        overall_fraud_rate_pct=overall_fraud_pct,
        q5_by_user=q5_user,
        q5_by_user_card=q5_card,
        q5_top_chains=card_samples[:5],
        q9_by_user=q9_user,
        q9_by_user_card=q9_card,
    )


def _flag_label(above_avg: bool, small_sample: bool) -> str:
    if not above_avg:
        return "Không"
    return "Có (cỡ mẫu nhỏ)" if small_sample else "Có"


def format_markdown(r: AnalysisB7Report) -> str:
    burst_header = (
        "| Thực thể | Tổng GD | Số chuỗi liên tiếp | Tổng GD trong chuỗi "
        "| Chuỗi dài nhất | Chuỗi có lỗi | Chuỗi có fraud |"
    )
    burst_sep = "|---|---:|---:|---:|---:|---:|---:|"
    lines = [
        "# Phân tích nâng cao (*) – Câu 5 và Câu 9 (Task B7)",
        "",
        f"- **Nguồn dữ liệu:** `{r.source}` ({r.total_transactions:,} giao dịch; "
        f"mẫu số hợp lệ tính tỷ lệ fraud: `{r.valid_fraud_label_transactions:,}`).",
        f"- **Ngưỡng câu 5 (giao dịch liên tiếp):** chuỗi có từ **`{r.min_chain_len}` "
        f"giao dịch trở lên**, khoảng cách giữa 2 giao dịch liền kề **`<= {r.window_minutes}` "
        "phút** (theo `transaction_date` + `transaction_time` gốc).",
        "- **Ngưỡng câu 9 (vượt trung bình):** so với mức trung bình toàn tập "
        f"**tỷ lệ lỗi = `{r.overall_error_rate_pct:.2f}%`** "
        f"(`{r.overall_error_count:,}/{r.total_transactions:,}`) và "
        f"**tỷ lệ fraud = `{r.overall_fraud_rate_pct:.2f}%`** "
        f"(`{r.overall_fraud_count:,}/{r.valid_fraud_label_transactions:,}`); "
        f"nhóm có `< {r.min_sample_size}` giao dịch được gắn lưu ý cỡ mẫu nhỏ.",
        "",
        "## Câu 5: Người dùng có nhiều giao dịch liên tiếp trong thời gian ngắn",
        "",
        "### Theo cấp `user_id`",
        "",
        burst_header,
        burst_sep,
    ]
    for s in r.q5_by_user:
        lines.append(
            f"| `{s.entity}` | {s.total_transactions:,} | {s.burst_chains:,} | "
            f"{s.tx_in_bursts:,} | {s.max_chain_len} | "
            f"{s.bursts_with_errors} | {s.bursts_with_fraud} |"
        )

    lines.extend(
        [
            "",
            "### Phân rã chi tiết theo thẻ `(user_id, card_id)`",
            "",
            burst_header,
            burst_sep,
        ]
    )
    for s in r.q5_by_user_card:
        lines.append(
            f"| `{s.entity}` | {s.total_transactions:,} | {s.burst_chains:,} | "
            f"{s.tx_in_bursts:,} | {s.max_chain_len} | "
            f"{s.bursts_with_errors} | {s.bursts_with_fraud} |"
        )

    if r.q5_top_chains:
        lines.extend(
            [
                "",
                "### Top 5 chuỗi giao dịch liên tiếp dày đặc nhất (theo từng thẻ)",
                "",
                "| Thẻ | Số GD | Bắt đầu | Kết thúc | Thời lượng (phút) "
                "| Tổng USD | Số lỗi | Số fraud |",
                "|---|---:|---|---|---:|---:|---:|---:|",
            ]
        )
        for c in r.q5_top_chains:
            lines.append(
                f"| `{c.entity}` | {c.tx_count} | `{c.start_time}` | `{c.end_time}` | "
                f"{c.duration_minutes:.1f} | {c.total_amount_usd} | "
                f"{c.error_count} | {c.fraud_count} |"
            )

    lines.extend(
        [
            "",
            "## Câu 9: Người dùng / thẻ có tỷ lệ lỗi hoặc fraud cao hơn mức trung bình",
            "",
            "### Theo cấp `user_id`",
            "",
            "| Thực thể | Tổng GD | Số lỗi | Tỷ lệ lỗi (%) | Số fraud "
            "| Tỷ lệ fraud (%) | Ghi chú |",
            "|---|---:|---:|---:|---:|---:|---|",
        ]
    )
    for s in r.q9_by_user:
        if s.small_sample:
            note = "Cỡ mẫu nhỏ"
        elif len(r.q9_by_user) == 1:
            note = "Tập duy nhất 1 user"
        else:
            note = ""
        lines.append(
            f"| `{s.entity}` | {s.total_transactions:,} | {s.error_count:,} | "
            f"{s.error_rate_pct:.2f}% | {s.fraud_count:,} | {s.fraud_rate_pct:.2f}% | {note} |"
        )

    lines.extend(
        [
            "",
            "### Phân rã chi tiết theo thẻ `(user_id, card_id)`",
            "",
            "| Thực thể | Tổng GD | Số lỗi | Tỷ lệ lỗi (%) | Vượt TB lỗi? "
            "| Số fraud | Tỷ lệ fraud (%) | Vượt TB fraud? | Lỗi phổ biến |",
            "|---|---:|---:|---:|---|---:|---:|---|---|",
        ]
    )
    for s in r.q9_by_user_card:
        err_flag = _flag_label(s.above_avg_error, s.small_sample)
        fr_flag = _flag_label(s.above_avg_fraud, s.small_sample)
        lines.append(
            f"| `{s.entity}` | {s.total_transactions:,} | {s.error_count:,} | "
            f"{s.error_rate_pct:.2f}% | {err_flag} | {s.fraud_count:,} | "
            f"{s.fraud_rate_pct:.2f}% | {fr_flag} | `{s.top_errors}` |"
        )

    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Phân tích (*) câu 5 và câu 9 bàn giao cho C (Task B7)."
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--run-id", help="Đọc dữ liệu từ 3 nhánh HDFS của Spark A5 theo run_id.")
    group.add_argument("--csv", help="Đọc trực tiếp từ file CSV nguồn (mặc định CSV_PATH).")
    parser.add_argument(
        "--window-minutes",
        type=int,
        default=10,
        help="Khoảng cách tối đa (phút) giữa 2 giao dịch liên tiếp (mặc định: 10).",
    )
    parser.add_argument(
        "--min-chain",
        type=int,
        default=3,
        help="Số giao dịch tối thiểu của một chuỗi liên tiếp (mặc định: 3).",
    )
    parser.add_argument(
        "--min-sample-size",
        type=int,
        default=100,
        help="Ngưỡng cỡ mẫu tối thiểu khi đánh giá tỷ lệ lỗi/fraud (mặc định: 100).",
    )
    parser.add_argument("--json", action="store_true", help="Xuất kết quả dạng JSON.")
    parser.add_argument("--out", help="Ghi kết quả Markdown ra file (ví dụ docs/analysis_b7.md).")
    args = parser.parse_args(argv)

    try:
        if args.run_id:
            records = load_records_from_hdfs(args.run_id)
            source_label = f"HDFS run_id={args.run_id}"
        else:
            csv_path = Path(args.csv or settings.csv_path)
            records = load_records_from_csv(csv_path)
            source_label = csv_path.as_posix()

        report = analyze_records(
            records,
            source=source_label,
            window_minutes=args.window_minutes,
            min_chain_len=args.min_chain,
            min_sample_size=args.min_sample_size,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"LỖI phân tích B7: {exc}", file=sys.stderr)
        return 1

    if args.json:
        output = json.dumps(asdict(report), ensure_ascii=False, indent=2)
    else:
        output = format_markdown(report)

    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(output, encoding="utf-8")
    else:
        print(output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
