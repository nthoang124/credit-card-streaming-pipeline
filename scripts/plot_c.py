"""Vẽ hình cho docs/analysis.md (Task C5, C6): mỗi câu 1, 2, 3, 4, 6, 7, 8 một file PNG.

    python -m pip install matplotlib
    python scripts/plot_c.py --csv data/User0_credit_card_transactions.csv

Chạy trên máy cá nhân: matplotlib chỉ dùng để vẽ hình, không thêm vào image tools.
Số liệu lấy từ cùng hàm và ngưỡng với analyze_c.py.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal
from pathlib import Path

import matplotlib
from analyze_c import MIN_EVENTS, RATE_FACTOR, city_key, fraud_episodes, large_cut, load

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import FuncFormatter, ScalarFormatter  # noqa: E402

BLUE, ORANGE, AQUA, MUTED = "#257de0", "#f47230", "#00b894", "#b6d5f8"
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 10, "text.color": INK, "axes.edgecolor": GRID,
    "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2, "axes.grid": True,
    "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True, "axes.titlesize": 12,
    "axes.titleweight": "bold", "axes.titlelocation": "left", "axes.spines.top": False,
    "axes.spines.right": False, "axes.spines.left": False, "xtick.major.size": 0,
    "ytick.major.size": 0, "legend.frameon": False, "figure.dpi": 150,
})


def vn(text: str) -> str:
    """1,234.5 → 1.234,5"""
    return text.translate(str.maketrans(",.", ".,"))


def barh(ax, labels, values, text, text_from: float = 0) -> None:
    """Thanh ngang, lớn nhất ở trên, nhãn ở đầu thanh (không lùi quá text_from)."""
    ax.barh(labels[::-1], values[::-1], color=BLUE, height=0.6)
    for i, (v, s) in enumerate(zip(values[::-1], text[::-1], strict=True)):
        ax.text(max(v, text_from), i, f" {vn(s)}", va="center", color=INK, fontsize=9)
    ax.grid(axis="y", visible=False)
    ax.set_xlim(0, max(values) * 1.15)


def main() -> None:
    parser = argparse.ArgumentParser(description="Vẽ hình câu 1–4, 6–8.")
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--out", type=Path, default=Path("docs/images"))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    txs, _ = load(args.csv)
    acc = [t for t in txs if t.status == "ACCEPTED"]
    frauds = [t for t in txs if t.status == "FRAUD"]

    def save(fig, name: str) -> None:
        for ax in fig.axes:
            for axis in (ax.xaxis, ax.yaxis):
                if isinstance(axis.get_major_formatter(), ScalarFormatter):
                    axis.set_major_formatter(FuncFormatter(lambda v, _: vn(f"{v:,g}")))
        fig.tight_layout()
        fig.savefig(args.out / name)
        plt.close(fig)

    # Câu 1: 3 giờ cao điểm tô đậm, các giờ khác nhạt
    by_hour = Counter(t.hour for t in acc)
    peak = {h for h, _ in by_hour.most_common(3)}
    fig, ax = plt.subplots(figsize=(8, 3.8))
    ax.bar(range(24), [by_hour[h] for h in range(24)], width=0.65,
           color=[BLUE if h in peak else MUTED for h in range(24)])
    for h in peak:
        ax.text(h, by_hour[h], vn(f"{by_hour[h]:,}"), ha="center", va="bottom", fontsize=9)
    ax.set(title="Câu 1: Số giao dịch accepted theo giờ", xticks=range(24), xlabel="Giờ trong ngày")
    ax.grid(axis="x", visible=False)
    save(fig, "c_cau1_gio.png")

    # Câu 2
    city_usd: defaultdict[str, Decimal] = defaultdict(Decimal)
    for t in acc:
        city_usd[city_key(t)] += t.amount
    top = sorted(city_usd.items(), key=lambda kv: -kv[1])[:10]
    fig, ax = plt.subplots(figsize=(8, 4))
    barh(ax, [c for c, _ in top], [float(v) / 1000 for _, v in top],
         [f"{v / 1000:,.1f}" for _, v in top])
    ax.set(title="Câu 2: 10 nơi có tổng giá trị cao nhất", xlabel="Nghìn USD (accepted)")
    save(fig, "c_cau2_thanh_pho.png")

    # Câu 3: hai thước đo khác đơn vị nên vẽ hai khung, không dùng hai trục
    m_n: Counter[str] = Counter(t.merchant for t in acc)
    m_usd: defaultdict[str, Decimal] = defaultdict(Decimal)
    mcc = {t.merchant: t.mcc for t in acc}
    for t in acc:
        m_usd[t.merchant] += t.amount

    def label(m: str) -> str:
        return f"…{m[-6:]} (MCC {mcc[m]})"

    by_n = [m for m, _ in m_n.most_common(8)]
    by_usd = sorted(m_usd, key=lambda m: -m_usd[m])[:8]
    fig, (a, b) = plt.subplots(1, 2, figsize=(11, 4))
    barh(a, [label(m) for m in by_n], [m_n[m] for m in by_n], [f"{m_n[m]:,}" for m in by_n])
    a.set(title="Câu 3: Theo số giao dịch", xlabel="Số giao dịch")
    barh(b, [label(m) for m in by_usd], [float(m_usd[m]) / 1000 for m in by_usd],
         [f"{m_usd[m] / 1000:,.1f}" for m in by_usd])
    b.set(title="Theo tổng giá trị", xlabel="Nghìn USD")
    save(fig, "c_cau3_merchant.png")

    # Câu 4: nhãn ghi số vụ / số sự kiện vì cỡ mẫu nhỏ
    limit = 100 * len(frauds) / len(txs) * RATE_FACTOR
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.8), width_ratios=[2, 3])
    for ax, key, name, title in (
        (axes[0], city_key, str, "Câu 4: Tỷ lệ fraud theo nơi"),
        (axes[1], lambda t: t.merchant, lambda m: f"…{m[-6:]}", "Theo merchant"),
    ):
        total, bad = Counter(map(key, txs)), Counter(map(key, frauds))
        rank = sorted((k for k in bad if total[k] >= MIN_EVENTS), key=lambda k: -bad[k] / total[k])
        barh(ax, [f"{name(k)} ({vn(f'{bad[k]}/{total[k]:,}')})" for k in rank],
             [100 * bad[k] / total[k] for k in rank],
             [f"{100 * bad[k] / total[k]:.2f}%" for k in rank], text_from=limit)
        ax.axvline(limit, color=INK2, linewidth=1.5, linestyle=(0, (4, 3)))
        ax.set(title=title, xlabel=f"% fraud; nét đứt = ngưỡng {vn(f'{limit:.2f}')}%",
               ylim=(min(-0.6, (len(rank) - 7) / 2), max(len(rank) - 0.4, (len(rank) + 5) / 2)))
    save(fig, "c_cau4_fraud.png")

    # Câu 6
    cut = large_cut(txs)
    total, large = Counter(t.hour // 3 for t in acc), Counter(
        t.hour // 3 for t in acc if t.amount >= cut
    )
    share = [100 * large[i] / total[i] for i in range(8)]
    fig, ax = plt.subplots(figsize=(8, 3.8))
    ax.bar([f"{i * 3:02d}–{i * 3 + 2:02d}h" for i in range(8)], share, width=0.5, color=BLUE)
    for i, v in enumerate(share):
        ax.text(i, v, vn(f"{v:.1f}%"), ha="center", va="bottom", fontsize=9)
    ax.set(title=f"Câu 6: Tỷ lệ giao dịch lớn (≥ {vn(f'{cut:,.2f}')} USD) trong từng khung giờ",
           ylabel="% giao dịch của khung giờ")
    ax.grid(axis="x", visible=False)
    save(fig, "c_cau6_gia_tri_lon.png")

    # Câu 7: theo đợt, chồng theo hình thức dùng thẻ
    eps = fraud_episodes(frauds)
    names = [f"{e[0].day:%d/%m/%Y}\n– {e[-1].day:%d/%m/%Y}" for e in eps]
    fig, ax = plt.subplots(figsize=(8, 3.8))
    base = [0] * len(eps)
    for kind, color in (("Swipe", BLUE), ("Online", ORANGE), ("Chip", AQUA)):
        n = [sum(t.use_chip.startswith(kind) for t in e) for e in eps]
        ax.bar(names, n, 0.35, bottom=base, color=color, edgecolor="white", linewidth=2, label=kind)
        base = [x + y for x, y in zip(base, n, strict=True)]
    for i, v in enumerate(base):
        ax.text(i, v, f"{v} vụ", ha="center", va="bottom", fontsize=9)
    ax.set(title=f"Câu 7: {len(frauds)} vụ fraud dồn vào {len(eps)} đợt", ylabel="Số vụ fraud",
           ylim=(0, max(base) * 1.15))
    ax.grid(axis="x", visible=False)
    ax.legend(loc="upper left", bbox_to_anchor=(1, 1))
    save(fig, "c_cau7_dot_fraud.png")

    # Câu 8: chia cho số ngày lịch của từng thứ
    first, last = min(t.day for t in txs), max(t.day for t in txs)
    days = Counter(date.fromordinal(o).weekday()
                   for o in range(first.toordinal(), last.toordinal() + 1))
    n_day = Counter(t.day.weekday() for t in acc)
    usd_day: defaultdict[int, float] = defaultdict(float)
    for t in acc:
        usd_day[t.day.weekday()] += float(t.amount)
    names = ["T2", "T3", "T4", "T5", "T6", "T7", "CN"]
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.6))
    for ax, vals, fmt, title in (
        (axes[0], [n_day[i] / days[i] for i in range(7)], ".2f", "Câu 8: Số giao dịch / ngày"),
        (axes[1], [usd_day[i] / days[i] for i in range(7)], ".0f", "Giá trị (USD) / ngày"),
    ):
        ax.bar(names, vals, width=0.5, color=[BLUE] * 5 + [ORANGE] * 2)
        for i, v in enumerate(vals):
            ax.text(i, v, vn(f"{v:{fmt}}"), ha="center", va="bottom", fontsize=9)
        ax.set(title=title)
        ax.grid(axis="x", visible=False)
    axes[1].legend(handles=[plt.Rectangle((0, 0), 1, 1, color=BLUE, label="Ngày thường"),
                            plt.Rectangle((0, 0), 1, 1, color=ORANGE, label="Cuối tuần")],
                   loc="upper left", bbox_to_anchor=(1, 1))
    save(fig, "c_cau8_ngay.png")
    print(f"Đã ghi 7 hình vào {args.out}")


if __name__ == "__main__":
    main()
