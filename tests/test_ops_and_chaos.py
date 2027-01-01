"""Unit test cho Daily Compaction (4B), Atomic Snapshot Rollback và Chaos Demo."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from demo_chaos import (  # noqa: E402
    MemoryHdfs,
    _make_accepted_row,
    _write_batch_csv,
    run_chaos_suite,
)

from common.config import settings  # noqa: E402
from export.ops import (  # noqa: E402
    RollbackError,
    compact_accepted_partition,
    rollback_published_snapshot,
)
from export.snapshot import build_snapshot, publish, resolve_inputs  # noqa: E402


def test_compaction_dry_run_and_execute_merges_and_deduplicates():
    hdfs = MemoryHdfs()
    run_id = "run_20261231_100000_test"
    ing_date = "2026-12-31"
    cutoff = "2026-12-31T23:59:59+07:00"

    # Ghi 4 batch nhỏ, trong đó EV2 bị ghi lặp ở batch 3 với processed_at muộn hơn
    _write_batch_csv(
        hdfs, settings, run_id, ing_date, 0,
        [_make_accepted_row(event_id="EV1", run_id=run_id, row_num=1, amount_usd="10.00")],
    )
    _write_batch_csv(
        hdfs,
        settings,
        run_id,
        ing_date,
        1,
        [
            _make_accepted_row(
                event_id="EV2",
                run_id=run_id,
                row_num=2,
                amount_usd="20.00",
                processed_at="2026-12-31T10:00:00+07:00",
            )
        ],
    )
    _write_batch_csv(
        hdfs,
        settings,
        run_id,
        ing_date,
        2,
        [_make_accepted_row(event_id="EV3", run_id=run_id, row_num=3, amount_usd="30.00")],
    )
    _write_batch_csv(
        hdfs,
        settings,
        run_id,
        ing_date,
        3,
        [
            _make_accepted_row(
                event_id="EV2",
                run_id=run_id,
                row_num=2,
                amount_usd="20.00",
                processed_at="2026-12-31T10:05:00+07:00",
            )
        ],
    )

    # Dry-run không làm thay đổi HDFS
    dry = compact_accepted_partition(run_id, ing_date, dry_run=True, hdfs_client=hdfs)[0]
    assert dry.status == "DRY_RUN"
    assert dry.source_file_count == 4
    assert dry.target_file_count == 1
    assert dry.file_reduction_pct == 75.0
    assert dry.raw_row_count == 4
    assert dry.unique_row_count == 3
    assert dry.duplicate_rows_removed == 1
    assert dry.total_amount_usd == "60.00"
    assert len(resolve_inputs(run_id, cutoff, hdfs_client=hdfs)["files"]) == 4

    # Chạy compaction thật: gộp 4 tệp -> 1 tệp duy nhất + audit JSON
    res = compact_accepted_partition(run_id, ing_date, dry_run=False, hdfs_client=hdfs)[0]
    assert res.status == "COMPACTED"
    assert res.source_file_count == 4
    assert res.target_file_count == 1
    assert res.unique_row_count == 3
    assert res.total_amount_usd == "60.00"
    assert res.total_amount_vnd == str(60 * 25720)

    # resolve_inputs & build_snapshot vẫn đọc 100% tương thích sau khi gộp!
    inputs_after = resolve_inputs(run_id, cutoff, hdfs_client=hdfs)
    assert len(inputs_after["files"]) == 1
    assert inputs_after["files"][0].endswith("/part-00000-compacted.csv")
    manifest = build_snapshot(inputs_after, "20261231_120000", hdfs_client=hdfs)
    assert manifest["row_count"] == 3
    assert manifest["total_amount_vnd"] == str(60 * 25720)

    # Chạy lại lần 2 -> SKIPPED (idempotent)
    again = compact_accepted_partition(run_id, ing_date, dry_run=False, hdfs_client=hdfs)[0]
    assert again.status == "SKIPPED"
    assert again.source_file_count == 1

    # Kiểm tra audit log compaction tồn tại
    audit_path = settings.hdfs_path(
        "audit", "reconciliation", f"compaction_{run_id}_{ing_date}.json"
    )
    with hdfs.read(audit_path) as f:
        audit = json.loads(f.read().decode("utf-8"))
    assert audit["status"] == "COMPACTED"
    assert audit["checksum_sha256"] == res.checksum_sha256


def test_compaction_restores_originals_on_swap_error():
    class FailingSwapHdfs(MemoryHdfs):
        def rename(self, src: str, dst: str) -> None:
            if dst.endswith("/part-00000-compacted.csv"):
                raise OSError("Simulated NameNode rename failure")
            super().rename(src, dst)

    hdfs = FailingSwapHdfs()
    run_id = "run_20261231_101500_fail"
    ing_date = "2026-12-31"
    for b in range(2):
        _write_batch_csv(
            hdfs,
            settings,
            run_id,
            ing_date,
            b,
            [
                _make_accepted_row(
                    event_id=f"E{b}", run_id=run_id, row_num=b + 1, amount_usd="15.00"
                )
            ],
        )

    with pytest.raises(OSError, match="Simulated NameNode rename failure"):
        compact_accepted_partition(run_id, ing_date, dry_run=False, hdfs_client=hdfs)

    # Cả 2 file gốc phải được khôi phục nguyên vẹn, không mất dữ liệu!
    files = resolve_inputs(run_id, "2026-12-31T23:59:59+07:00", hdfs_client=hdfs)["files"]
    assert len(files) == 2


def test_rollback_snapshot_verifies_sha256_and_swaps_atomically():
    hdfs = MemoryHdfs()
    ing_date = "2026-12-31"
    cutoff = "2026-12-31T23:59:59+07:00"

    # Công bố snapshot 1 (2 GD, $30)
    run1 = "run_20261231_090000_v1"
    _write_batch_csv(
        hdfs, settings, run1, ing_date, 0,
        [
            _make_accepted_row(event_id="A1", run_id=run1, row_num=1, amount_usd="10.00"),
            _make_accepted_row(event_id="A2", run_id=run1, row_num=2, amount_usd="20.00"),
        ],
    )
    inputs_1 = resolve_inputs(run1, cutoff, hdfs_client=hdfs)
    m1 = build_snapshot(inputs_1, "20261231_090500", hdfs_client=hdfs)
    publish("20261231_090500", hdfs_client=hdfs)

    # Công bố snapshot 2 (1 GD, $99) -> snapshot 1 chuyển sang *.prev.*
    run2 = "run_20261231_100000_v2"
    _write_batch_csv(
        hdfs, settings, run2, ing_date, 0,
        [_make_accepted_row(event_id="B1", run_id=run2, row_num=1, amount_usd="99.00")],
    )
    inputs_2 = resolve_inputs(run2, cutoff, hdfs_client=hdfs)
    build_snapshot(inputs_2, "20261231_100500", hdfs_client=hdfs)
    publish("20261231_100500", hdfs_client=hdfs)

    # Dry-run rollback
    dry = rollback_published_snapshot(dry_run=True, hdfs_client=hdfs)
    assert dry["status"] == "DRY_RUN"
    assert dry["from_snapshot_id"] == "20261231_100500"
    assert dry["to_snapshot_id"] == "20261231_090500"

    # Rollback thật -> published quay về 20261231_090500, còn 20261231_100500 được giữ sang .prev!
    rb = rollback_published_snapshot(reason="Sai tỷ giá bản v2", dry_run=False, hdfs_client=hdfs)
    assert rb["status"] == "ROLLED_BACK"
    assert rb["from_snapshot_id"] == "20261231_100500"
    assert rb["to_snapshot_id"] == "20261231_090500"
    assert rb["verified_checksum_sha256"] == m1["checksum_sha256"]

    pub_dir = settings.hdfs_path("reports", "published")
    with hdfs.read(f"{pub_dir}/manifest.json") as f:
        cur_m = json.loads(f.read().decode("utf-8"))
    with hdfs.read(f"{pub_dir}/manifest.prev.json") as f:
        prev_m = json.loads(f.read().decode("utf-8"))
    assert cur_m["snapshot_id"] == "20261231_090500"
    assert prev_m["snapshot_id"] == "20261231_100500"
    assert hdfs.status(rb["audit_path"], strict=False) is not None


def test_rollback_blocks_if_prev_is_corrupted_or_missing():
    hdfs = MemoryHdfs()
    with pytest.raises(RollbackError, match="thiếu transactions.prev.csv"):
        rollback_published_snapshot(hdfs_client=hdfs)

    # Ghi 2 bản rồi cố tình làm hỏng 1 byte của transactions.prev.csv
    ing_date = "2026-12-31"
    cutoff = "2026-12-31T23:59:59+07:00"
    run1 = "run_20261231_090000_c1"
    _write_batch_csv(
        hdfs, settings, run1, ing_date, 0,
        [_make_accepted_row(event_id="C1", run_id=run1, row_num=1, amount_usd="10.00")],
    )
    in_c1 = resolve_inputs(run1, cutoff, hdfs_client=hdfs)
    build_snapshot(in_c1, "20261231_090100", hdfs_client=hdfs)
    publish("20261231_090100", hdfs_client=hdfs)

    run2 = "run_20261231_091000_c2"
    _write_batch_csv(
        hdfs, settings, run2, ing_date, 0,
        [_make_accepted_row(event_id="C2", run_id=run2, row_num=1, amount_usd="20.00")],
    )
    in_c2 = resolve_inputs(run2, cutoff, hdfs_client=hdfs)
    build_snapshot(in_c2, "20261231_091100", hdfs_client=hdfs)
    publish("20261231_091100", hdfs_client=hdfs)

    pub_dir = settings.hdfs_path("reports", "published")
    with hdfs.read(f"{pub_dir}/transactions.prev.csv") as f:
        bad_bytes = f.read().replace(b"257200", b"999999")
    hdfs.write(f"{pub_dir}/transactions.prev.csv", data=bad_bytes, overwrite=True)

    with pytest.raises(RollbackError, match="không khớp checksum"):
        rollback_published_snapshot(hdfs_client=hdfs)

    # Bản công bố hiện tại vẫn giữ nguyên không đổi
    with hdfs.read(f"{pub_dir}/manifest.json") as f:
        assert json.loads(f.read().decode("utf-8"))["snapshot_id"] == "20261231_091100"


def test_chaos_demo_suite_local_passes_all_4_scenarios():
    report = run_chaos_suite(live=False)
    assert report["mode"] == "LOCAL_MEMORY"
    assert report["published_snapshot_untouched"] is True

    s1 = report["scenarios"]["id_swap_trap"]
    assert s1["blocked"] is True
    assert s1["audit_status"] == "BLOCKED"
    assert s1["count_matched"] is True
    assert s1["sum_usd_matched"] is True
    assert s1["two_way_id_matched"] is False
    assert s1["missing_in_hdfs"] == ["TX004"]
    assert s1["extra_in_hdfs"] == ["TX999"]

    s2 = report["scenarios"]["one_cent_corruption"]
    assert s2["blocked"] is True
    assert s2["two_way_id_matched"] is True
    assert s2["sum_usd_matched"] is False

    s3 = report["scenarios"]["idempotent_replay"]
    assert s3["raw_input_rows"] == 8
    assert s3["snapshot_row_count"] == 5
    assert s3["dedup_exact_match"] is True

    s4 = report["scenarios"]["daily_compaction"]
    assert s4["status"] == "COMPACTED"
    assert s4["source_files"] == 4
    assert s4["target_files"] == 1
    assert s4["file_reduction_pct"] == 75.0
