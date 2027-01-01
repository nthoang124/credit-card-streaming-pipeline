"""Kịch bản Chaos Demo 1 lệnh chứng minh sống Circuit Breaker, Idempotency & Compaction.

Hỗ trợ 2 chế độ:
- Mặc định (`--local`): chạy hoàn toàn trên HDFS bộ nhớ (không cần bật Docker, chạy < 1 giây),
  gọi trực tiếp `verify_reconciliation_gate`, `build_snapshot`, `compact_accepted_partition`.
- Trực tiếp (`--live`): chạy thẳng trên Hadoop HDFS thật trong Docker với `run_id` cách ly
  (`run_chaos_demo_*`), KHÔNG đụng tới `/credit_card/reports/published/`, ghi Audit Log `BLOCKED`
  lên HDFS thật để mở xem trên Hadoop UI (:9870), và hỗ trợ `--cleanup` dọn sạch sau demo.

Ví dụ:
    python scripts/demo_chaos.py
    python scripts/demo_chaos.py --live --cleanup
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import sys
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from common.config import Settings, settings  # noqa: E402
from common.schemas import ACCEPTED_COLUMNS  # noqa: E402
from export.ops import compact_accepted_partition  # noqa: E402
from export.readiness import (  # noqa: E402
    KafkaRunSnapshot,
    ReconciliationGateError,
    verify_reconciliation_gate,
)
from export.snapshot import build_snapshot, resolve_inputs  # noqa: E402


class MemoryHdfs:
    """Mô phỏng tối giản WebHDFS InsecureClient dùng cho chế độ `--local`."""

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        self.dirs: set[str] = {"/"}

    def _norm(self, path: str) -> str:
        return "/" + path.strip("/") if path.strip("/") else "/"

    def makedirs(self, path: str) -> None:
        cur = ""
        for part in self._norm(path).strip("/").split("/"):
            if not part:
                continue
            cur = f"{cur}/{part}"
            self.dirs.add(cur)

    def status(self, path: str, strict: bool = True) -> dict[str, Any] | None:
        p = self._norm(path)
        if p in self.files:
            return {"type": "FILE", "length": len(self.files[p])}
        if p in self.dirs:
            return {"type": "DIRECTORY", "length": 0}
        if strict:
            raise FileNotFoundError(p)
        return None

    def list(self, path: str, status: bool = False) -> list[Any]:
        p = self._norm(path)
        if p not in self.dirs:
            raise FileNotFoundError(p)
        prefix = "/" if p == "/" else p + "/"
        children: dict[str, dict[str, Any]] = {}
        for fp, data in self.files.items():
            if fp.startswith(prefix):
                rel = fp[len(prefix) :]
                if "/" not in rel:
                    children[rel] = {"type": "FILE", "length": len(data)}
                else:
                    top = rel.split("/", 1)[0]
                    children.setdefault(top, {"type": "DIRECTORY", "length": 0})
        for dp in self.dirs:
            if dp.startswith(prefix):
                rel = dp[len(prefix) :]
                if rel and "/" not in rel:
                    children.setdefault(rel, {"type": "DIRECTORY", "length": 0})
        names = sorted(children)
        if status:
            return [(n, children[n]) for n in names]
        return names

    @contextmanager
    def read(self, path: str, encoding: str | None = None):
        p = self._norm(path)
        if p not in self.files:
            raise FileNotFoundError(p)
        if encoding is not None:
            yield io.StringIO(self.files[p].decode(encoding))
        else:
            yield io.BytesIO(self.files[p])

    def write(self, path: str, data: bytes | str, overwrite: bool = False) -> None:
        p = self._norm(path)
        if not overwrite and p in self.files:
            raise FileExistsError(p)
        parent = p.rsplit("/", 1)[0] or "/"
        self.makedirs(parent)
        self.files[p] = data.encode("utf-8") if isinstance(data, str) else bytes(data)

    def delete(self, path: str, recursive: bool = False) -> bool:
        p = self._norm(path)
        if p in self.files:
            del self.files[p]
            return True
        if p in self.dirs:
            prefix = p + "/"
            has_child = any(k.startswith(prefix) for k in self.files) or any(
                d.startswith(prefix) for d in self.dirs
            )
            if has_child and not recursive:
                raise OSError(f"Directory not empty: {p}")
            for k in [k for k in self.files if k.startswith(prefix)]:
                del self.files[k]
            for d in [d for d in self.dirs if d == p or d.startswith(prefix)]:
                self.dirs.discard(d)
            return True
        return False

    def rename(self, src: str, dst: str) -> None:
        s, d = self._norm(src), self._norm(dst)
        parent = d.rsplit("/", 1)[0] or "/"
        self.makedirs(parent)
        if s in self.files:
            self.files[d] = self.files.pop(s)
            return
        if s in self.dirs:
            prefix = s + "/"
            new_files = {}
            for k in [k for k in self.files if k.startswith(prefix)]:
                new_files[d + k[len(s) :]] = self.files.pop(k)
            self.files.update(new_files)
            moved_dirs = [dp for dp in self.dirs if dp == s or dp.startswith(prefix)]
            for dp in moved_dirs:
                self.dirs.discard(dp)
                self.dirs.add(d + dp[len(s) :])
            return
        raise FileNotFoundError(s)


def _make_accepted_row(
    *,
    event_id: str,
    run_id: str,
    row_num: int,
    amount_usd: str,
    fx_rate: int = 25720,
    processed_at: str = "2026-12-31T10:00:00+07:00",
) -> dict[str, str]:
    usd = Decimal(amount_usd)
    vnd = int((usd * Decimal(fx_rate)).quantize(Decimal("1")))
    return {
        "event_id": event_id,
        "run_id": run_id,
        "source_file_id": "chaos_demo",
        "source_row_number": str(row_num),
        "user_id": "0",
        "card_id": "0",
        "transaction_date": "2026-12-31",
        "transaction_date_display": "31/12/2026",
        "transaction_time": f"10:00:{row_num:02d}",
        "read_at": "2026-12-31T09:59:55+07:00",
        "processed_at": processed_at,
        "fx_date": "2026-12-31",
        "merchant_name": "-727612092139916043",
        "merchant_city": "ONLINE",
        "merchant_state": "",
        "zip": "",
        "mcc": "5411",
        "use_chip": "Online Transaction",
        "amount_usd": amount_usd,
        "fx_rate": f"{fx_rate}.00",
        "amount_vnd": str(vnd),
        "fx_source": "Vietcombank",
        "fx_rate_type": "Transfer",
    }


def _rows_to_csv_bytes(rows: list[dict[str, str]]) -> bytes:
    buf = io.StringIO(newline="")
    writer = csv.DictWriter(buf, ACCEPTED_COLUMNS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8")


def _write_batch_csv(
    client: Any,
    cfg: Settings,
    run_id: str,
    ing_date: str,
    batch_id: int,
    rows: list[dict[str, str]],
) -> str:
    path = cfg.hdfs_path(
        "processed",
        "accepted",
        f"run_id={run_id}",
        f"ingestion_date={ing_date}",
        f"batch_id={batch_id}",
        f"part-00000-chaos-b{batch_id}.csv",
    )
    client.write(path, data=_rows_to_csv_bytes(rows), overwrite=True)
    return path


def _snapshot_published_manifest(client: Any, cfg: Settings) -> bytes | None:
    p = cfg.hdfs_path("reports", "published", "manifest.json")
    if client.status(p, strict=False) is None:
        return None
    with client.read(p) as r:
        return r.read()


def run_chaos_suite(
    *,
    live: bool = False,
    cleanup: bool = False,
    cfg: Settings = settings,
) -> dict[str, Any]:
    """Thực thi trọn bộ 4 kịch bản Chaos Demo và trả về báo cáo tổng hợp."""
    if live:
        from hdfs import InsecureClient

        client: Any = InsecureClient(cfg.webhdfs_url, user=cfg.hdfs_user)
    else:
        client = MemoryHdfs()
        # Tắt cảnh báo mạng khi chạy --local trừ khi người dùng chủ động bật ở --live
        cfg = replace(
            cfg,
            zalo_bot_token=None,
            zalo_chat_id=None,
            alert_webhook_url=None,
        )

    ts_tag = datetime.now(ZoneInfo(cfg.timezone)).strftime("%Y%m%d_%H%M%S")
    ing_date = "2026-12-31"
    cutoff = "2026-12-31T23:59:59+07:00"
    pub_before = _snapshot_published_manifest(client, cfg)

    created_runs: list[str] = []
    created_snaps: list[str] = []
    created_audits: list[str] = []
    results: dict[str, Any] = {"mode": "LIVE_HDFS" if live else "LOCAL_MEMORY", "scenarios": {}}

    try:
        # ------------------------------------------------------------------
        # CA 1: BẪY TRÁO ID (TX004 -> TX999, đúng Slide 9 Seminar 2)
        # Count khớp (4 == 4), Sum khớp ($100.00 == $100.00), nhưng ID 2 chiều LỆCH!
        # ------------------------------------------------------------------
        run_id_1 = f"run_chaos_idswap_{ts_tag}"
        snap_id_1 = "20990101_000001"
        created_runs.append(run_id_1)
        created_snaps.append(snap_id_1)

        hdfs_rows_1 = [
            _make_accepted_row(event_id="TX001", run_id=run_id_1, row_num=1, amount_usd="25.00"),
            _make_accepted_row(event_id="TX002", run_id=run_id_1, row_num=2, amount_usd="25.00"),
            _make_accepted_row(event_id="TX003", run_id=run_id_1, row_num=3, amount_usd="25.00"),
            _make_accepted_row(event_id="TX999", run_id=run_id_1, row_num=4, amount_usd="25.00"),
        ]
        _write_batch_csv(client, cfg, run_id_1, ing_date, 0, hdfs_rows_1)
        inputs_1 = resolve_inputs(run_id_1, cutoff, hdfs_client=client)
        build_snapshot(inputs_1, snap_id_1, hdfs_client=client)

        kafka_snap_1 = KafkaRunSnapshot(
            topic=cfg.kafka_topic,
            deliveries=4,
            event_ids={"TX001", "TX002", "TX003", "TX004"},
            missing_event_id_count=0,
            valid_amount_usd_by_id={
                "TX001": Decimal("25.00"),
                "TX002": Decimal("25.00"),
                "TX003": Decimal("25.00"),
                "TX004": Decimal("25.00"),
            },
        )
        blocked_1 = False
        err_msg_1 = ""
        try:
            verify_reconciliation_gate(
                run_id_1,
                snap_id_1,
                cfg=cfg,
                hdfs_client=client,
                kafka_scanner=lambda _r: kafka_snap_1,
            )
        except ReconciliationGateError as exc:
            blocked_1 = True
            err_msg_1 = str(exc)

        audit_1_path = cfg.hdfs_path("audit", "reconciliation", f"snapshot_id={snap_id_1}.json")
        created_audits.append(audit_1_path)
        with client.read(audit_1_path) as f:
            audit_1 = json.loads(f.read().decode("utf-8"))

        results["scenarios"]["id_swap_trap"] = {
            "blocked": blocked_1,
            "audit_status": audit_1["status"],
            "count_matched": audit_1["invariants"]["count_matches_source_to_target"],
            "sum_usd_matched": audit_1["invariants"]["sum_usd_matches_source_to_target"],
            "two_way_id_matched": audit_1["invariants"]["two_way_id_match_kafka_hdfs"],
            "missing_in_hdfs": audit_1["missing_in_hdfs_sample"],
            "extra_in_hdfs": audit_1["extra_in_hdfs_sample"],
            "audit_path": audit_1_path,
            "error": err_msg_1,
        }

        # ------------------------------------------------------------------
        # CA 2: LỆCH TIỀN $0.01 (Count khớp, ID khớp 100%, nhưng Sum USD lệch $0.01!)
        # ------------------------------------------------------------------
        run_id_2 = f"run_chaos_sumdrift_{ts_tag}"
        snap_id_2 = "20990101_000002"
        created_runs.append(run_id_2)
        created_snaps.append(snap_id_2)

        hdfs_rows_2 = [
            _make_accepted_row(event_id="TX001", run_id=run_id_2, row_num=1, amount_usd="25.00"),
            _make_accepted_row(event_id="TX002", run_id=run_id_2, row_num=2, amount_usd="25.00"),
            _make_accepted_row(event_id="TX003", run_id=run_id_2, row_num=3, amount_usd="25.00"),
            _make_accepted_row(event_id="TX004", run_id=run_id_2, row_num=4, amount_usd="24.99"),
        ]
        _write_batch_csv(client, cfg, run_id_2, ing_date, 0, hdfs_rows_2)
        inputs_2 = resolve_inputs(run_id_2, cutoff, hdfs_client=client)
        build_snapshot(inputs_2, snap_id_2, hdfs_client=client)

        kafka_snap_2 = KafkaRunSnapshot(
            topic=cfg.kafka_topic,
            deliveries=4,
            event_ids={"TX001", "TX002", "TX003", "TX004"},
            missing_event_id_count=0,
            valid_amount_usd_by_id={
                "TX001": Decimal("25.00"),
                "TX002": Decimal("25.00"),
                "TX003": Decimal("25.00"),
                "TX004": Decimal("25.00"),
            },
        )
        blocked_2 = False
        err_msg_2 = ""
        try:
            verify_reconciliation_gate(
                run_id_2,
                snap_id_2,
                cfg=cfg,
                hdfs_client=client,
                kafka_scanner=lambda _r: kafka_snap_2,
            )
        except ReconciliationGateError as exc:
            blocked_2 = True
            err_msg_2 = str(exc)

        audit_2_path = cfg.hdfs_path("audit", "reconciliation", f"snapshot_id={snap_id_2}.json")
        created_audits.append(audit_2_path)
        with client.read(audit_2_path) as f:
            audit_2 = json.loads(f.read().decode("utf-8"))

        results["scenarios"]["one_cent_corruption"] = {
            "blocked": blocked_2,
            "audit_status": audit_2["status"],
            "two_way_id_matched": audit_2["invariants"]["two_way_id_match_kafka_hdfs"],
            "sum_usd_matched": audit_2["invariants"]["sum_usd_matches_source_to_target"],
            "kafka_usd": audit_2["sums"]["kafka_valid_amount_usd"],
            "hdfs_usd": audit_2["sums"]["hdfs_valid_amount_usd"],
            "audit_path": audit_2_path,
            "error": err_msg_2,
        }

        # ------------------------------------------------------------------
        # CA 3: IDEMPOTENCY / REPLAY (5 GD gốc + 3 GD gửi lặp = 8 dòng -> snapshot còn đúng 5 dòng!)
        # ------------------------------------------------------------------
        run_id_3 = f"run_chaos_replay_{ts_tag}"
        snap_id_3 = "20990101_000003"
        created_runs.append(run_id_3)
        created_snaps.append(snap_id_3)

        orig_rows = [
            _make_accepted_row(event_id=f"EV_{i}", run_id=run_id_3, row_num=i, amount_usd="100.00")
            for i in range(1, 6)
        ]
        # Bơm lặp lại 3 giao dịch đầu với processed_at muộn hơn ở batch_id=1
        replay_rows = [
            _make_accepted_row(
                event_id=f"EV_{i}",
                run_id=run_id_3,
                row_num=i,
                amount_usd="100.00",
                processed_at="2026-12-31T10:05:00+07:00",
            )
            for i in range(1, 4)
        ]
        _write_batch_csv(client, cfg, run_id_3, ing_date, 0, orig_rows)
        _write_batch_csv(client, cfg, run_id_3, ing_date, 1, replay_rows)

        inputs_3 = resolve_inputs(run_id_3, cutoff, hdfs_client=client)
        manifest_3 = build_snapshot(inputs_3, snap_id_3, hdfs_client=client)
        expected_vnd_3 = str(5 * 100 * 25720)
        results["scenarios"]["idempotent_replay"] = {
            "raw_input_rows": len(orig_rows) + len(replay_rows),
            "snapshot_row_count": manifest_3["row_count"],
            "snapshot_total_vnd": manifest_3["total_amount_vnd"],
            "expected_total_vnd": expected_vnd_3,
            "dedup_exact_match": (
                manifest_3["row_count"] == 5 and manifest_3["total_amount_vnd"] == expected_vnd_3
            ),
        }

        # ------------------------------------------------------------------
        # CA 4: DAILY COMPACTION (4 small files -> 1 file duy nhất, giảm 75% metadata!)
        # ------------------------------------------------------------------
        run_id_4 = f"run_chaos_compact_{ts_tag}"
        created_runs.append(run_id_4)
        for b_idx in range(4):
            _write_batch_csv(
                client,
                cfg,
                run_id_4,
                ing_date,
                b_idx,
                [
                    _make_accepted_row(
                        event_id=f"CMP_{b_idx + 1}",
                        run_id=run_id_4,
                        row_num=b_idx + 1,
                        amount_usd="50.00",
                    )
                ],
            )
        comp_res = compact_accepted_partition(
            run_id_4, ingestion_date=ing_date, dry_run=False, hdfs_client=client, cfg=cfg
        )[0]
        created_audits.append(
            cfg.hdfs_path("audit", "reconciliation", f"compaction_{run_id_4}_{ing_date}.json")
        )
        results["scenarios"]["daily_compaction"] = {
            "status": comp_res.status,
            "source_files": comp_res.source_file_count,
            "target_files": comp_res.target_file_count,
            "file_reduction_pct": comp_res.file_reduction_pct,
            "unique_rows": comp_res.unique_row_count,
            "total_usd": comp_res.total_amount_usd,
            "total_vnd": comp_res.total_amount_vnd,
        }

        # Xác minh bản công bố thật cho Power BI hoàn toàn KHÔNG BỊ ẢNH HƯỞNG
        pub_after = _snapshot_published_manifest(client, cfg)
        results["published_snapshot_untouched"] = pub_before == pub_after

    finally:
        if live and cleanup:
            for r_id in created_runs:
                run_path = cfg.hdfs_path("processed", "accepted", f"run_id={r_id}")
                client.delete(run_path, recursive=True)
            for s_id in created_snaps:
                snap_path = cfg.hdfs_path("reports", "staging", f"snapshot_id={s_id}")
                client.delete(snap_path, recursive=True)
            for a_path in created_audits:
                client.delete(a_path, recursive=False)
            results["cleaned_up"] = True

    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Chaos Demo 1 lệnh chứng minh Circuit Breaker, Idempotency & Daily Compaction."
    )
    parser.add_argument(
        "--live",
        action="store_true",
        help="Chạy trên Hadoop HDFS đang bật (dùng run_id cách ly, không đụng published/).",
    )
    parser.add_argument(
        "--cleanup",
        action="store_true",
        help="Tự động xóa các thư mục chaos tạm trên HDFS sau khi chạy --live xong.",
    )
    parser.add_argument("--json", action="store_true", help="In toàn bộ kết quả dạng JSON.")
    args = parser.parse_args(argv)

    res = run_chaos_suite(live=args.live, cleanup=args.cleanup)
    if args.json:
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0

    s1 = res["scenarios"]["id_swap_trap"]
    s2 = res["scenarios"]["one_cent_corruption"]
    s3 = res["scenarios"]["idempotent_replay"]
    s4 = res["scenarios"]["daily_compaction"]

    print(f"================ CHAOS DEMO ({res['mode']}) ================")
    print("\n[CA 1] BẪY TRÁO ID (Slide 9 Seminar 2: TX004 -> TX999)")
    print(f"  Count khớp (4 == 4)         : {s1['count_matched']}")
    print(f"  Sum USD khớp (100 == 100)   : {s1['sum_usd_matched']}")
    print(
        f"  ID 2 chiều left_anti khớp   : {s1['two_way_id_matched']}  "
        f"(thiếu={s1['missing_in_hdfs']}, thừa={s1['extra_in_hdfs']})"
    )
    print(f"  => KẾT QUẢ CIRCUIT BREAKER  : {s1['audit_status']} (chặn publish={s1['blocked']})")
    if args.live and not args.cleanup:
        print(f"  => Xem bằng chứng trên HDFS : {s1['audit_path']}")

    print("\n[CA 2] LỆCH TIỀN $0.01 (Data Corruption: 100.00 vs 99.99 USD)")
    print(f"  ID 2 chiều khớp 100%        : {s2['two_way_id_matched']}")
    print(
        f"  Sum USD khớp                : {s2['sum_usd_matched']}  "
        f"(Kafka={s2['kafka_usd']} vs HDFS={s2['hdfs_usd']})"
    )
    print(f"  => KẾT QUẢ CIRCUIT BREAKER  : {s2['audit_status']} (chặn publish={s2['blocked']})")

    print("\n[CA 3] CHỐNG TRÙNG LẶP KHI REPLAY / RETRY (Idempotency)")
    print(f"  Tổng dòng đầu vào (5 + 3)   : {s3['raw_input_rows']} dòng")
    print(
        f"  Snapshot sau loại trùng     : {s3['snapshot_row_count']} dòng | "
        f"VND={s3['snapshot_total_vnd']} (kỳ vọng={s3['expected_total_vnd']})"
    )
    dedup_label = "PASS (KHÔNG NHÂN ĐÔI TIỀN)" if s3["dedup_exact_match"] else "FAIL"
    print(f"  => KẾT QUẢ CHỐNG TRÙNG      : {dedup_label}")

    print("\n[CA 4] DAILY COMPACTION TRÊN HDFS (Nguyên tắc 4B — Small File Problem)")
    print(
        f"  Gộp tệp nhỏ                 : {s4['source_files']} tệp → "
        f"{s4['target_files']} tệp duy nhất (giảm {s4['file_reduction_pct']:.1f}% metadata)"
    )
    print(
        f"  Đối soát sau gộp            : {s4['unique_rows']} dòng | "
        f"USD={s4['total_usd']} | VND={s4['total_vnd']} | trạng thái={s4['status']}"
    )

    print("\n[BẢO VỆ POWER BI]")
    print(f"  published/manifest.json không hề bị thay đổi: {res['published_snapshot_untouched']}")
    if res.get("cleaned_up"):
        print("  Đã tự động dọn sạch các thư mục chaos tạm trên HDFS (--cleanup).")
    print("============================================================")

    all_ok = (
        s1["blocked"]
        and s2["blocked"]
        and s3["dedup_exact_match"]
        and s4["status"] == "COMPACTED"
        and res["published_snapshot_untouched"]
    )
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
