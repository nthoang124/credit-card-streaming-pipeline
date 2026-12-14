from __future__ import annotations

import io
from pathlib import Path
from typing import Any

from common.config import Settings
from common.schemas import SOURCE_COLUMNS
from scripts.analyze_user_behavior import (
    analyze_records,
    format_markdown,
    load_records_from_csv,
    load_records_from_hdfs,
)


class _FakeHdfs:
    """Mô phỏng cây thư mục WebHDFS tối giản cho unit test."""

    def __init__(self, files: dict[str, str]) -> None:
        self.files = {k.rstrip("/"): v for k, v in files.items()}

    def _children(self, path: str) -> dict[str, str]:
        prefix = path.rstrip("/") + "/"
        children: dict[str, str] = {}
        for full_path in self.files:
            if not full_path.startswith(prefix):
                continue
            head, sep, _ = full_path[len(prefix) :].partition("/")
            if sep:
                children[head] = "DIRECTORY"
            else:
                children.setdefault(head, "FILE")
        return children

    def status(self, path: str, strict: bool = True) -> dict[str, Any] | None:
        clean = path.rstrip("/")
        if clean in self.files:
            return {"type": "FILE", "length": len(self.files[clean])}
        if self._children(clean):
            return {"type": "DIRECTORY"}
        if strict:
            raise FileNotFoundError(clean)
        return None

    def list(self, path: str, status: bool = False) -> list[Any]:
        children = self._children(path)
        if status:
            return [(name, {"type": kind}) for name, kind in sorted(children.items())]
        return sorted(children.keys())

    def read(self, path: str, encoding: str = "utf-8") -> io.StringIO:
        return io.StringIO(self.files[path.rstrip("/")])


def test_analyze_records_detects_bursts_and_above_average_risk(tmp_path: Path) -> None:
    csv_file = tmp_path / "multi_user.csv"
    lines = [
        ",".join(SOURCE_COLUMNS),
        # User 0 Card 0: 3 giao dịch liên tiếp trong 6 phút (08:00, 08:03, 08:06), có 1 lỗi
        "0,0,2026,12,1,08:00,$10.00,Swipe,100,LA,CA,90001.0,5411,,No",
        "0,0,2026,12,1,08:03,$20.00,Swipe,100,LA,CA,90001.0,5411,Bad PIN,No",
        "0,0,2026,12,1,08:06,$30.00,Swipe,100,LA,CA,90001.0,5411,,No",
        # User 0 Card 0: 1 giao dịch cách xa (12:00) bị fraud
        "0,0,2026,12,1,12:00,$500.00,Online,200,ONLINE,,,4900,,Yes",
        # User 1 Card 0: 4 giao dịch rời rạc, không lỗi, không fraud
        "1,0,2026,12,1,09:00,$15.00,Swipe,100,NY,NY,10001.0,5411,,No",
        "1,0,2026,12,1,10:00,$15.00,Swipe,100,NY,NY,10001.0,5411,,No",
        "1,0,2026,12,1,11:00,$15.00,Swipe,100,NY,NY,10001.0,5411,,No",
        "1,0,2026,12,1,12:00,$15.00,Swipe,100,NY,NY,10001.0,5411,,No",
    ]
    csv_file.write_text("\n".join(lines) + "\n", encoding="utf-8")

    records = load_records_from_csv(csv_file)
    report = analyze_records(
        records,
        source=csv_file.as_posix(),
        window_minutes=10,
        min_chain_len=3,
        min_sample_size=2,
    )

    # Câu 5: User 0 có 1 chuỗi 3 GD (6 phút), User 1 có 0 chuỗi
    assert report.q5_by_user[0].entity == "user=0"
    assert report.q5_by_user[0].burst_chains == 1
    assert report.q5_by_user[0].max_chain_len == 3
    assert report.q5_by_user[0].bursts_with_errors == 1
    assert report.q5_by_user[1].burst_chains == 0

    # Câu 9: TB toàn tập = 1/8 lỗi (12.5%) và 1/8 fraud (12.5%); User 0 = 25% vượt TB cả 2
    assert report.overall_error_rate_pct == 12.5
    assert report.overall_fraud_rate_pct == 12.5
    u0 = next(x for x in report.q9_by_user if x.entity == "user=0")
    u1 = next(x for x in report.q9_by_user if x.entity == "user=1")
    assert u0.above_avg_error is True and u0.above_avg_fraud is True
    assert u1.above_avg_error is False and u1.above_avg_fraud is False

    md = format_markdown(report)
    assert "Câu 5:" in md and "Câu 9:" in md


def test_load_records_from_hdfs_combines_three_branches_and_deduplicates() -> None:
    run_id = "run_b7_hdfs"
    acc = f"/credit_card/processed/accepted/run_id={run_id}/ingestion_date=2026-12-14"
    frd = f"/credit_card/audit/fraud/run_id={run_id}/ingestion_date=2026-12-14"
    rej = f"/credit_card/audit/rejected/run_id={run_id}/ingestion_date=2026-12-14"

    hdfs = _FakeHdfs(
        {
            f"{acc}/batch_id=0/part-00000.csv": (
                "event_id,user_id,card_id,transaction_date,transaction_time,"
                "amount_usd,merchant_name,merchant_city\n"
                "e1,0,0,2026-12-01,08:00:00,10.00,100,LA\n"
                "e1,0,0,2026-12-01,08:00:00,10.00,100,LA\n"
            ),
            f"{frd}/batch_id=0/part-00000.csv": (
                "event_id,user_id,card_id,transaction_date,transaction_time,"
                "amount_usd,merchant_name,merchant_city,errors,is_fraud\n"
                "e2,0,0,2026-12-01,08:02:00,200.00,200,ONLINE,,true\n"
            ),
            f"{rej}/batch_id=0/part-00000.csv": (
                "event_id,reason_code,user_id,card_id,transaction_date,transaction_time,"
                "amount_usd,merchant_name,merchant_city,errors\n"
                "e3,SOURCE_ERROR,0,0,2026-12-01,08:04:00,30.00,100,LA,Bad PIN\n"
            ),
        }
    )

    records = load_records_from_hdfs(
        run_id,
        cfg=Settings(hdfs_base_path="/credit_card"),
        hdfs_client=hdfs,
    )
    # e1 bị trùng 2 dòng trong accepted phải được loại trùng còn 3 sự kiện duy nhất
    assert len(records) == 3
    report = analyze_records(records, source=f"HDFS {run_id}", window_minutes=10, min_chain_len=3)
    assert report.overall_fraud_count == 1
    assert report.overall_error_count == 1
    assert report.q5_by_user[0].burst_chains == 1
    assert report.q5_by_user[0].bursts_with_fraud == 1
