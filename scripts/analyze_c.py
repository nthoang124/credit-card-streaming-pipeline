"""Phân tích (*) câu 1, 2, 3, 4, 6, 7, 8 (Task C5, C6) trên CSV nguồn.

    docker compose run --rm tools python scripts/analyze_c.py --csv <csv> --out docs/analysis_c.md
    python scripts/analyze_c.py --csv data/User0_credit_card_transactions.csv

Đọc CSV nguồn (SOURCE_COLUMNS) thay vì HDFS: CSV có đủ mọi sự kiện (accepted, fraud, lỗi), nên
mẫu số tỷ lệ fraud là tổng sự kiện như C_powerbi.md yêu cầu. Trạng thái gán theo đúng thứ tự
DATA_CONTRACT mục 4: fraud trước, rồi lỗi nguồn, còn lại accepted. Số tiền tính bằng USD.
"""

from __future__ import annotations

import argparse
import csv
import statistics
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path

# Ngưỡng ghi rõ trong báo cáo (C_powerbi.md: "ghi rõ ngưỡng")
TOP_N = 10
RATE_FACTOR = 2  # "cao bất thường" = tỷ lệ ≥ 2 lần mức chung
MIN_EVENTS = 30  # nhóm ít hơn số sự kiện này không xếp hạng tỷ lệ (cỡ mẫu nhỏ)
LOW_HOUR_SHARE = Decimal("0.01")  # giờ chiếm < 1% giao dịch là giờ vắng bất thường
LARGE_QUANTILE = 95  # "giá trị lớn" = từ phân vị 95 của số tiền dương trở lên
EPISODE_GAP_DAYS = 30  # hai vụ fraud cách nhau > 30 ngày thuộc hai đợt khác nhau
WARMUP_YEARS = 2  # bỏ các năm đầu khi thử luật "merchant mới": chưa đủ lịch sử mua


@dataclass(frozen=True)
class Tx:
    at: datetime
    card: str
    amount: Decimal
    merchant: str
    city: str
    state: str
    mcc: str
    use_chip: str
    status: str  # ACCEPTED | FRAUD | SOURCE_ERROR

    @property
    def day(self) -> date:
        return self.at.date()

    @property
    def hour(self) -> int:
        return self.at.hour


def load(csv_path: Path) -> tuple[list[Tx], int]:
    """Các giao dịch đọc được và số dòng bỏ qua vì sai ngày, giờ, tiền hoặc nhãn fraud."""
    txs: list[Tx] = []
    skipped = 0
    with csv_path.open(encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            fraud = row["Is Fraud?"].strip()
            try:
                hour, minute = (int(x) for x in row["Time"].strip().split(":"))
                at = datetime(
                    int(row["Year"]), int(row["Month"]), int(row["Day"]), hour, minute
                )
                amount = Decimal(row["Amount"].strip().replace("$", "").replace(",", ""))
                if fraud not in ("Yes", "No") or not amount.is_finite():
                    raise ValueError
            except (ValueError, InvalidOperation):
                skipped += 1
                continue
            status = (
                "FRAUD" if fraud == "Yes"
                else "SOURCE_ERROR" if row["Errors?"].strip()
                else "ACCEPTED"
            )
            txs.append(Tx(
                at, row["Card"].strip(), amount, row["Merchant Name"].strip(),
                row["Merchant City"].strip(), row["Merchant State"].strip(), row["MCC"].strip(),
                row["Use Chip"].strip(), status,
            ))
    return txs, skipped


def pct(part: int, whole: int) -> str:
    return f"{part / whole * 100:.2f}%" if whole else "-"


def usd(value: Decimal) -> str:
    return f"{value:,.2f}"


def table(headers: list[str], rows: list[list[object]]) -> list[str]:
    out = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return out + [""]


def city_key(t: Tx) -> str:
    # Gộp kèm bang: cùng tên thành phố có thể ở nhiều bang (Portland ME/OR)
    return t.city if not t.state else f"{t.city}, {t.state}"


def rate_table(events: list[Tx], key, overall: Decimal, label: str) -> list[str]:
    """Tỷ lệ fraud theo nhóm, mẫu số = mọi sự kiện của nhóm. Chỉ xếp hạng nhóm đủ MIN_EVENTS."""
    total: Counter[str] = Counter(key(t) for t in events)
    fraud: Counter[str] = Counter(key(t) for t in events if t.status == "FRAUD")
    ranked = sorted(
        (k for k in total if total[k] >= MIN_EVENTS and fraud[k]),
        key=lambda k: (-fraud[k] / total[k], -fraud[k], k),
    )
    rows = [
        [f"`{k}`", total[k], fraud[k], pct(fraud[k], total[k]),
         "Có" if Decimal(fraud[k]) / total[k] >= overall * RATE_FACTOR else "Không"]
        for k in ranked[:TOP_N]
    ]
    small = sum(1 for k in total if total[k] < MIN_EVENTS and fraud[k])
    lines = table([label, "Tổng sự kiện", "Số fraud", "Tỷ lệ fraud", "Bất thường?"], rows)
    if small:
        note = f"\n_{small} nhóm có fraud nhưng dưới {MIN_EVENTS} sự kiện, không xếp hạng._"
        lines.insert(-1, note)
    return lines


def large_cut(txs: list[Tx]) -> Decimal | None:
    """Ngưỡng "giá trị lớn": phân vị LARGE_QUANTILE của số tiền dương trong giao dịch accepted."""
    positive = [t.amount for t in txs if t.status == "ACCEPTED" and t.amount > 0]
    if len(positive) < 2:
        return None
    return Decimal(str(statistics.quantiles(positive, n=100)[LARGE_QUANTILE - 1]))


def fraud_episodes(frauds: list[Tx]) -> list[list[Tx]]:
    """Gom các vụ fraud thành đợt: vụ sau cách vụ trước ≤ EPISODE_GAP_DAYS thì cùng đợt."""
    out: list[list[Tx]] = []
    for t in sorted(frauds, key=lambda t: t.at):
        if out and t.at - out[-1][-1].at <= timedelta(days=EPISODE_GAP_DAYS):
            out[-1].append(t)
        else:
            out.append([t])
    return out


def rule_table(txs: list[Tx]) -> list[list[object]]:
    """Thử các luật cảnh báo trên dữ liệu đã có: số cảnh báo, số fraud bắt được, độ chính xác.

    Chỉ dùng thông tin có trước giao dịch đang xét (merchant đã thấy trên thẻ, 24 giờ gần nhất).
    """
    if not txs:
        return []
    start = min(t.at for t in txs).year + WARMUP_YEARS
    cut = large_cut(txs)
    seen: defaultdict[str, set[str]] = defaultdict(set)
    last_new: dict[str, datetime] = {}
    hits: defaultdict[str, list[Tx]] = defaultdict(list)
    for t in sorted(txs, key=lambda t: t.at):
        online = t.use_chip.startswith("Online")
        new = t.merchant not in seen[t.card]
        burst = t.card in last_new and t.at - last_new[t.card] <= timedelta(hours=24)
        if t.at.year >= start:
            for name, hit in (
                ("Giao dịch online", online),
                ("Giá trị lớn (câu 6)", cut is not None and t.amount >= cut),
                ("Merchant mới với thẻ", new),
                ("Online + merchant mới", online and new),
                ("Online + merchant mới + đã có merchant mới khác trong 24 giờ",
                 online and new and burst),
            ):
                if hit:
                    hits[name].append(t)
        seen[t.card].add(t.merchant)
        if new:
            last_new[t.card] = t.at
    total = sum(t.status == "FRAUD" for t in txs if t.at.year >= start)
    rows = []
    for name, found in sorted(hits.items(), key=lambda kv: -len(kv[1])):
        n = sum(t.status == "FRAUD" for t in found)
        rows.append([name, len(found), f"{n}/{total}", pct(n, len(found))])
    return rows


def analyze(txs: list[Tx], source: str, skipped: int) -> str:
    acc = [t for t in txs if t.status == "ACCEPTED"]
    frauds = [t for t in txs if t.status == "FRAUD"]
    n_all, n_acc = len(txs), len(acc)
    fraud_rate = Decimal(len(frauds)) / n_all if n_all else Decimal(0)
    status = Counter(t.status for t in txs)

    out = [
        "# Phân tích (*) câu 1, 2, 3, 4, 6, 7, 8 (Task C5, C6)",
        "",
        f"- **Nguồn:** `{source}`: {n_all:,} sự kiện đọc được,"
        f" bỏ qua {skipped} dòng sai định dạng.",
        f"- **Trạng thái:** accepted {status['ACCEPTED']:,} · lỗi nguồn {status['SOURCE_ERROR']:,}"
        f" · fraud {status['FRAUD']:,} (tỷ lệ fraud chung {pct(len(frauds), n_all)}).",
        "- **Số tiền:** USD trong CSV nguồn. VND = USD × tỷ giá ngày đọc, cùng một hệ số cho mọi"
        " giao dịch của một phiên, nên thứ hạng và tỷ trọng không đổi khi quy sang VND.",
        "- **Phạm vi:** câu 1, 2, 3, 6, 8 dùng giao dịch accepted (giống báo cáo Power BI);"
        " câu 4, 7 dùng mọi sự kiện có nhãn fraud hợp lệ làm mẫu số.",
        f"- **Ngưỡng:** \"bất thường\" = tỷ lệ ≥ {RATE_FACTOR} lần mức chung và nhóm có"
        f" ≥ {MIN_EVENTS} sự kiện; giờ vắng = chiếm < {LOW_HOUR_SHARE:.0%} giao dịch;"
        f" \"giá trị lớn\" = từ phân vị {LARGE_QUANTILE} của số tiền dương trở lên.",
        "",
    ]

    # Câu 1: giờ cao điểm, giờ bất thường
    by_hour = Counter(t.hour for t in acc)
    err_hour = Counter(t.hour for t in txs if t.status == "SOURCE_ERROR")
    all_hour = Counter(t.hour for t in txs)
    err_rate = Decimal(status["SOURCE_ERROR"]) / n_all if n_all else Decimal(0)
    out += ["## Câu 1: Khung giờ nhiều giao dịch nhất, giờ bất thường", ""]
    out += table(
        ["Giờ", "Số GD accepted", "Tỷ trọng", "Tổng USD", "Tỷ lệ lỗi (mọi sự kiện)", "Ghi chú"],
        [
            [f"{h:02d}h", by_hour[h], pct(by_hour[h], n_acc),
             usd(sum((t.amount for t in acc if t.hour == h), Decimal(0))),
             pct(err_hour[h], all_hour[h]),
             "; ".join(filter(None, [
                 "vắng" if n_acc and Decimal(by_hour[h]) / n_acc < LOW_HOUR_SHARE else "",
                 "lỗi cao" if all_hour[h] >= MIN_EVENTS
                 and Decimal(err_hour[h]) / all_hour[h] >= err_rate * RATE_FACTOR else "",
             ]))]
            for h in range(24)
        ],
    )
    peak = [f"{h:02d}h ({c:,} GD)" for h, c in by_hour.most_common(3)]
    out += [f"Cao điểm: {', '.join(peak)}.", ""]

    # Câu 2: thành phố
    city_usd: defaultdict[str, Decimal] = defaultdict(Decimal)
    city_n: Counter[str] = Counter()
    for t in acc:
        city_usd[city_key(t)] += t.amount
        city_n[city_key(t)] += 1
    total_usd = sum(city_usd.values(), Decimal(0))
    out += ["## Câu 2: Thành phố có tổng giá trị cao nhất", ""]
    out += table(
        ["Thành phố", "Số GD", "Tổng USD", "Tỷ trọng giá trị"],
        [[f"`{c}`", city_n[c], usd(v), pct(int(v * 100), int(total_usd * 100))]
         for c, v in sorted(city_usd.items(), key=lambda kv: -kv[1])[:TOP_N]],
    )
    out += [f"Có {len(city_usd)} thành phố (kể cả `ONLINE`). Dân số/vị trí không có trong CSV,"
            " cần nguồn ngoài (ghi rõ nguồn khi so sánh).", ""]

    # Câu 3: merchant
    m_usd: defaultdict[str, Decimal] = defaultdict(Decimal)
    m_n: Counter[str] = Counter()
    m_info: dict[str, str] = {}
    for t in acc:
        m_usd[t.merchant] += t.amount
        m_n[t.merchant] += 1
        m_info.setdefault(t.merchant, f"{t.mcc} · {city_key(t)}")
    rows = lambda order: [  # noqa: E731
        [f"`{m}`", m_info[m], m_n[m], usd(m_usd[m])] for m in order[:TOP_N]
    ]
    out += ["## Câu 3: Merchant có số lượng / giá trị cao nhất", "", "**Theo số giao dịch**", ""]
    out += table(["Merchant", "MCC · nơi đầu tiên", "Số GD", "Tổng USD"],
                 rows(sorted(m_n, key=lambda m: (-m_n[m], m))))
    out += ["**Theo tổng giá trị**", ""]
    out += table(["Merchant", "MCC · nơi đầu tiên", "Số GD", "Tổng USD"],
                 rows(sorted(m_usd, key=lambda m: (-m_usd[m], m))))

    # Câu 4: tỷ lệ fraud theo thành phố / merchant
    out += ["## Câu 4: Thành phố / merchant có tỷ lệ fraud cao bất thường", "",
            f"Tỷ lệ fraud chung: {pct(len(frauds), n_all)} ({len(frauds)}/{n_all:,}).", "",
            "**Theo thành phố**", ""]
    out += rate_table(txs, city_key, fraud_rate, "Thành phố")
    out += ["**Theo merchant**", ""]
    out += rate_table(txs, lambda t: t.merchant, fraud_rate, "Merchant")

    # Câu 6: giao dịch giá trị lớn
    out += ["## Câu 6: Giao dịch giá trị lớn xảy ra khi nào, ở đâu", ""]
    cut = large_cut(txs)
    if cut is not None:
        large = [t for t in acc if t.amount >= cut]
        out += [f"Ngưỡng phân vị {LARGE_QUANTILE}: **≥ {usd(cut)} USD** → {len(large):,} giao dịch"
                f" ({pct(len(large), n_acc)} số GD accepted).", ""]
        band = lambda h: f"{h // 3 * 3:02d}–{h // 3 * 3 + 2:02d}h"  # noqa: E731
        lb, ab = Counter(band(t.hour) for t in large), Counter(band(t.hour) for t in acc)
        out += table(["Khung giờ", "GD lớn", "Tỷ trọng trong GD lớn", "Tỷ trọng trong mọi GD",
                      "% GD của khung giờ là GD lớn"],
                     [[b, lb[b], pct(lb[b], len(large)), pct(ab[b], n_acc), pct(lb[b], ab[b])]
                      for b in sorted(ab)])
        lc = Counter(city_key(t) for t in large)
        ac, am = Counter(city_key(t) for t in acc), Counter(t.mcc for t in acc)
        out += table(["Thành phố", "GD lớn", "Tỷ trọng", "% GD của nhóm là GD lớn"],
                     [[f"`{c}`", n, pct(n, len(large)), pct(n, ac[c])]
                      for c, n in lc.most_common(5)])
        lm = Counter(t.mcc for t in large)
        out += table(["MCC", "GD lớn", "Tỷ trọng", "% GD của nhóm là GD lớn"],
                     [[f"`{c}`", n, pct(n, len(large)), pct(n, am[c])]
                      for c, n in lm.most_common(5)])

    # Câu 7: xu hướng fraud
    out += ["## Câu 7: Xu hướng giao dịch fraud", ""]
    if frauds:
        out += [f"**Theo đợt** (hai vụ cách nhau > {EPISODE_GAP_DAYS} ngày là hai đợt)", ""]
        out += table(
            ["Đợt", "Số fraud", "Theo thẻ", "Theo hình thức"],
            [[f"{e[0].day:%d/%m/%Y} – {e[-1].day:%d/%m/%Y}", len(e),
              ", ".join(f"card={k}: {n}" for k, n in Counter(t.card for t in e).most_common()),
              ", ".join(f"{k.split()[0]}: {n}"
                        for k, n in Counter(t.use_chip for t in e).most_common())]
             for e in fraud_episodes(frauds)],
        )
        first_hits = sum(len({t.card for t in e}) for e in fraud_episodes(frauds))
        out += [f"Nếu khóa thẻ ngay sau vụ đầu tiên của mỗi thẻ trong mỗi đợt, chặn được tối đa"
                f" {len(frauds) - first_hits}/{len(frauds)} vụ.", ""]
        for title, key in (
            ("Hình thức dùng thẻ", lambda t: t.use_chip),
            ("Khung giờ", lambda t: f"{t.hour // 3 * 3:02d}–{t.hour // 3 * 3 + 2:02d}h"),
            ("Năm", lambda t: str(t.day.year)),
            ("MCC", lambda t: t.mcc),
        ):
            fc, tc = Counter(key(t) for t in frauds), Counter(key(t) for t in txs)
            rows7 = [[f"`{k}`", n, pct(n, len(frauds)), pct(tc[k], n_all), pct(n, tc[k])]
                     for k, n in sorted(fc.items(), key=lambda kv: (-kv[1], kv[0]))[:TOP_N]]
            out += [f"**Theo {title.lower()}**", ""]
            out += table([title, "Số fraud", "Tỷ trọng trong fraud", "Tỷ trọng trong mọi sự kiện",
                          "Tỷ lệ fraud của nhóm"], rows7)
        amt_f = statistics.median(t.amount for t in frauds)
        amt_a = statistics.median(t.amount for t in acc) if acc else Decimal(0)
        out += [f"Trung vị số tiền: fraud {usd(amt_f)} USD, accepted {usd(amt_a)} USD.", ""]
    else:
        out += ["Không có giao dịch fraud.", ""]

    # Câu 8: ngày thường / cuối tuần, chia cho số ngày lịch để so sánh công bằng
    out += ["## Câu 8: Ngày thường so với cuối tuần", ""]
    if txs:
        first, last = min(t.day for t in txs), max(t.day for t in txs)
        days = Counter(
            "Cuối tuần" if date.fromordinal(o).weekday() >= 5 else "Ngày thường"
            for o in range(first.toordinal(), last.toordinal() + 1)
        )
        grp = lambda t: "Cuối tuần" if t.day.weekday() >= 5 else "Ngày thường"  # noqa: E731
        rows8 = []
        for g in ("Ngày thường", "Cuối tuần"):
            a = [t for t in acc if grp(t) == g]
            e = [t for t in txs if grp(t) == g]
            s = sum((t.amount for t in a), Decimal(0))
            rows8.append([
                g, days[g], len(a), f"{len(a) / days[g]:.2f}", usd(s / days[g]),
                usd(s / len(a)) if a else "-",
                pct(sum(t.status == "SOURCE_ERROR" for t in e), len(e)),
                pct(sum(t.status == "FRAUD" for t in e), len(e)),
            ])
        out += [f"Khoảng ngày: {first:%d/%m/%Y} – {last:%d/%m/%Y}.", ""]
        out += table(["Nhóm", "Số ngày lịch", "Số GD", "GD / ngày", "USD / ngày", "USD / GD",
                      "Tỷ lệ lỗi", "Tỷ lệ fraud"], rows8)

    # Căn cứ cho câu 10: luật cảnh báo nào thực sự trúng fraud
    out += ["## Thử luật cảnh báo fraud (căn cứ câu 10)", "",
            f"Bỏ {WARMUP_YEARS} năm đầu vì chưa đủ lịch sử merchant."
            " Luật chọn sau khi đã xem dữ liệu"
            f" và chỉ có {len(frauds)}"
            " vụ fraud, nên cần kiểm lại trên dữ liệu khác trước khi dùng.",
            ""]
    out += table(["Luật", "Số cảnh báo", "Fraud bắt được", "Độ chính xác"], rule_table(txs))
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Phân tích (*) câu 1–4, 6–8 trên CSV nguồn.")
    parser.add_argument("--csv", required=True, help="CSV nguồn theo SOURCE_COLUMNS")
    parser.add_argument("--out", help="Ghi Markdown ra file thay vì in ra màn hình")
    args = parser.parse_args(argv)
    path = Path(args.csv)
    if not path.is_file():
        print(f"Không tìm thấy file CSV: {path}", file=sys.stderr)
        return 1
    txs, skipped = load(path)
    report = analyze(txs, path.name, skipped)
    if args.out:
        Path(args.out).write_text(report, encoding="utf-8")
    else:
        sys.stdout.reconfigure(encoding="utf-8")
        print(report)
    return 0


if __name__ == "__main__":
    sys.exit(main())
