from __future__ import annotations

from pathlib import Path

from common.schemas import SOURCE_COLUMNS
from scripts.analyze_c import analyze, load, main

ROWS = [
    # User,Card,Year,Month,Day,Time,Amount,Use Chip,Merchant,City,State,Zip,MCC,Errors?,Is Fraud?
    "0,0,2024,1,6,13:05,$10.00,Swipe Transaction,-111,La Verne,CA,91750.0,5411,,No",  # thứ Bảy
    "0,0,2024,1,8,13:10,$30.00,Swipe Transaction,-111,La Verne,CA,91750.0,5411,,No",  # thứ Hai
    "0,1,2024,1,8,02:00,$-5.00,Chip Transaction,222,ONLINE,,,4900,,No",  # hoàn tiền
    "0,1,2024,1,9,23:59,$99.00,Online Transaction,222,ONLINE,,,4900,Bad PIN,Yes",  # fraud + lỗi
    "0,1,2024,1,9,08:00,$7.00,Swipe Transaction,333,Portland,OR,97201.0,5812,Bad PIN,No",
    "0,1,2024,2,30,08:00,$7.00,Swipe Transaction,333,Portland,ME,04101.0,5812,,No",  # sai ngày
]


def _csv(tmp_path: Path) -> Path:
    path = tmp_path / "src.csv"
    path.write_text(",".join(SOURCE_COLUMNS) + "\n" + "\n".join(ROWS) + "\n", encoding="utf-8")
    return path


def test_status_order_and_skipped_rows(tmp_path: Path) -> None:
    txs, skipped = load(_csv(tmp_path))
    assert skipped == 1
    # Fraud xét trước lỗi nguồn (DATA_CONTRACT mục 4); số âm là hoàn tiền, vẫn accepted
    assert [t.status for t in txs] == [
        "ACCEPTED", "ACCEPTED", "ACCEPTED", "FRAUD", "SOURCE_ERROR",
    ]


def test_report_rates_and_weekend(tmp_path: Path) -> None:
    txs, skipped = load(_csv(tmp_path))
    report = analyze(txs, "src.csv", skipped)
    # Mẫu số fraud là mọi sự kiện (5), không phải accepted (3)
    assert "fraud 1 (tỷ lệ fraud chung 20.00%)" in report
    # 06/01–09/01/2024: 1 ngày cuối tuần (thứ Bảy 6, Chủ nhật 7 → 2 ngày), 2 ngày thường
    assert "| Cuối tuần | 2 | 1 | 0.50 | 5.00 | 10.00 |" in report
    assert "| Ngày thường | 2 | 2 | 1.00 | 12.50 | 12.50 |" in report
    # Thành phố gộp kèm bang
    assert "`La Verne, CA`" in report


def test_main_writes_file(tmp_path: Path) -> None:
    out = tmp_path / "a.md"
    assert main(["--csv", str(_csv(tmp_path)), "--out", str(out)]) == 0
    assert out.read_text(encoding="utf-8").startswith("# Phân tích (*)")
    assert main(["--csv", str(tmp_path / "khong_co.csv")]) == 1
