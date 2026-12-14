"""Test export.snapshot với HDFS giả (không cần cụm)."""

from __future__ import annotations

import csv
import hashlib
import io
import json
from datetime import datetime

import pytest
from hdfs.util import HdfsError

from common.schemas import ACCEPTED_COLUMNS, PUBLISHED_COLUMNS
from export.snapshot import (
    ACCEPTED_DIR,
    PUBLISHED_DIR,
    SNAPSHOTS_DIR,
    STAGING_DIR,
    build_snapshot,
    publish,
    resolve_inputs,
)
from scripts.upload_accepted_fixture import FIXTURE, split_parts, to_csv

R1 = "run_20261202_090000_a0aa01"
R2 = "run_20261203_090000_a0aa02"


class FakeHdfs:
    """Giả lập InsecureClient.list/status từ danh sách đường dẫn file.

    Như HDFS thật: thư mục chỉ tồn tại khi có file bên trong, list() thư mục không có thì ném
    HdfsError, status(strict=False) trả None.
    """

    def __init__(self, files: list[str]):
        self.files = {f"{ACCEPTED_DIR}/{f}" for f in files}

    def status(self, path: str, strict: bool = True):
        path = path.rstrip("/")
        if path in self.files:
            return {"type": "FILE"}
        if any(f.startswith(path + "/") for f in self.files):
            return {"type": "DIRECTORY"}
        if strict:
            raise HdfsError(f"File does not exist: {path}")
        return None

    def list(self, path: str, status: bool = False):
        if (self.status(path, strict=False) or {}).get("type") != "DIRECTORY":
            raise HdfsError(f"File does not exist: {path}")
        prefix = path.rstrip("/") + "/"
        children: dict[str, str] = {}
        for f in self.files:
            if f.startswith(prefix):
                name, _, rest = f[len(prefix):].partition("/")
                children[name] = "DIRECTORY" if rest else "FILE"
        return [(name, {"type": kind}) for name, kind in children.items()]


def layout() -> FakeHdfs:
    return FakeHdfs([
        "_SUCCESS",
        "_spark_metadata/0",
        "_temporary/0/part-99999.csv",
        f"run_id={R1}/ingestion_date=2026-12-02/part-00001.csv",
        f"run_id={R1}/ingestion_date=2026-12-02/part-00000.csv",
        f"run_id={R1}/ingestion_date=2026-12-02/.part-00000.csv.crc",
        f"run_id={R1}/ingestion_date=2026-12-02/_temporary/0/part-00002.csv",
        f"run_id={R1}/ingestion_date=2026-12-03/part-00000.csv",
        f"run_id={R2}/ingestion_date=2026-12-03/part-00000.csv",
        f"run_id={R2}/ingestion_date=2026-12-03/_SUCCESS",
    ])


def p(rel: str) -> str:
    return f"{ACCEPTED_DIR}/{rel}"


def test_chon_run_id_moi_nhat_khi_khong_truyen():
    out = resolve_inputs(None, "2026-12-08T00:30:00+07:00", hdfs_client=layout())
    assert out == {
        "run_id": R2,
        "cutoff": "2026-12-08T00:30:00+07:00",
        "files": [p(f"run_id={R2}/ingestion_date=2026-12-03/part-00000.csv")],
    }


def test_bo_file_an_temporary_va_sap_xep():
    out = resolve_inputs(R1, "2026-12-08T00:30:00+07:00", hdfs_client=layout())
    assert out["files"] == [
        p(f"run_id={R1}/ingestion_date=2026-12-02/part-00000.csv"),
        p(f"run_id={R1}/ingestion_date=2026-12-02/part-00001.csv"),
        p(f"run_id={R1}/ingestion_date=2026-12-03/part-00000.csv"),
    ]


def test_doc_batch_a5_da_cong_bo_cung_part_file_cu():
    partition = f"run_id={R1}/ingestion_date=2026-12-02"
    hdfs = FakeHdfs([
        f"{partition}/part-legacy.csv",
        f"{partition}/batch_id=3/part-00000.csv",
        f"{partition}/batch_id=4.staging/part-00000.csv",
        f"{partition}/batch_id=3/_temporary/part-00001.csv",
    ])
    report = resolve_inputs(R1, "2026-12-08T00:30:00+07:00", hdfs_client=hdfs)
    assert set(report["files"]) == {
        p(f"{partition}/part-legacy.csv"),
        p(f"{partition}/batch_id=3/part-00000.csv"),
    }


def test_bo_partition_sau_ngay_cutoff_theo_gio_viet_nam():
    # 2026-12-01T17:30Z = 2026-12-02 00:30 giờ VN: chỉ lấy ingestion_date ≤ 2026-12-02
    out = resolve_inputs(R1, "2026-12-01T17:30:00+00:00", hdfs_client=layout())
    assert out["files"] == [
        p(f"run_id={R1}/ingestion_date=2026-12-02/part-00000.csv"),
        p(f"run_id={R1}/ingestion_date=2026-12-02/part-00001.csv"),
    ]


def test_run_id_khong_ton_tai():
    with pytest.raises(FileNotFoundError, match="run_khong_co"):
        resolve_inputs("run_khong_co", "2026-12-08T00:30:00+07:00", hdfs_client=layout())


def test_khong_co_file_truoc_cutoff():
    with pytest.raises(FileNotFoundError, match="chưa có part-file"):
        resolve_inputs(R2, "2026-12-02T00:30:00+07:00", hdfs_client=layout())


def test_chua_co_run_nao():
    with pytest.raises(FileNotFoundError, match="Chưa có run_id"):
        resolve_inputs(None, "2026-12-08T00:30:00+07:00", hdfs_client=FakeHdfs(["_SUCCESS"]))


def test_khong_truyen_run_id_bo_qua_run_moi_hon_cutoff():
    # R2 mới hơn nhưng chỉ có 2026-12-03: cutoff 2026-12-02 23:30 phải lấy R1, như lúc chạy lần đầu
    out = resolve_inputs(None, "2026-12-02T23:30:00+07:00", hdfs_client=layout())
    assert out["run_id"] == R1
    assert out["files"] == [
        p(f"run_id={R1}/ingestion_date=2026-12-02/part-00000.csv"),
        p(f"run_id={R1}/ingestion_date=2026-12-02/part-00001.csv"),
    ]


@pytest.mark.parametrize(
    ("cutoff", "expected"),
    [
        ("2026-12-03T00:30:00+07:00", R1),  # R2 cùng ngày cutoff nhưng bắt đầu 09:00
        ("2026-12-03T08:59:59+07:00", R1),
        ("2026-12-03T09:00:00+07:00", R2),  # đúng giây bắt đầu
        ("2026-12-03T01:59:59Z", R1),  # 08:59:59 giờ VN
        ("2026-12-03T02:00:00Z", R2),  # 09:00:00 giờ VN
    ],
)
def test_khong_truyen_run_id_bo_run_bat_dau_sau_cutoff_trong_ngay(cutoff, expected):
    assert resolve_inputs(None, cutoff, hdfs_client=layout())["run_id"] == expected


def test_khong_truyen_run_id_khong_run_nao_kip_cutoff():
    with pytest.raises(FileNotFoundError, match="Chưa có run_id nào có part-file"):
        resolve_inputs(None, "2026-12-01T00:30:00+07:00", hdfs_client=layout())


def test_chua_co_thu_muc_accepted():
    with pytest.raises(FileNotFoundError, match="chưa tồn tại"):
        resolve_inputs(None, "2026-12-08T00:30:00+07:00", hdfs_client=FakeHdfs([]))


def test_cutoff_thieu_mui_gio():
    with pytest.raises(ValueError, match="múi giờ"):
        resolve_inputs(R1, "2026-12-08T00:30:00", hdfs_client=layout())


# ---------- build_snapshot (D3) ----------

SID = "20261208_003012"
CUTOFF = "2026-12-08T00:30:00+07:00"
STAGING = f"{STAGING_DIR}/snapshot_id={SID}"


class MemHdfs(FakeHdfs):
    """FakeHdfs có nội dung file: thêm read / write / delete / rename."""

    def __init__(self, contents: dict[str, str]):
        self.data = {p(k): v.encode() for k, v in contents.items()}

    @property
    def files(self) -> set[str]:
        return set(self.data)

    def rename(self, src, dst):
        # WebHDFS: đích đã tồn tại hoặc nguồn không có thì RENAME thất bại
        if src not in self.data or dst in self.data:
            raise HdfsError(f"Unable to rename {src!r} to {dst!r}")
        self.data[dst] = self.data.pop(src)

    def read(self, path):
        return io.BytesIO(self.data[path])

    def write(self, path, data, overwrite=False):
        if path in self.data and not overwrite:
            raise HdfsError(f"{path} already exists")
        self.data[path] = data

    def delete(self, path, recursive=False):
        for k in [k for k in self.data if k == path or k.startswith(path + "/")]:
            del self.data[k]


def fixture_rows(run_id: str = R1) -> list[dict]:
    with FIXTURE.open(encoding="utf-8", newline="") as f:
        return [r for r in csv.DictReader(f) if r["run_id"] == run_id]


def hdfs_with(*parts: list[dict], run_id: str = R1, date: str = "2026-12-02") -> MemHdfs:
    return MemHdfs({
        f"run_id={run_id}/ingestion_date={date}/part-{i:05d}.csv": to_csv(rows)
        for i, rows in enumerate(parts)
    })


def build(hdfs: MemHdfs, run_id: str = R1, cutoff: str = CUTOFF) -> dict:
    return build_snapshot(resolve_inputs(run_id, cutoff, hdfs), SID, hdfs)


def staged(hdfs: MemHdfs) -> list[dict]:
    content = hdfs.data[f"{STAGING}/transactions.csv"].decode("utf-8")
    return list(csv.DictReader(io.StringIO(content, newline="")))


# Số mong đợi: data/fixtures/README.md
@pytest.mark.parametrize(
    ("run_id", "date", "total"),
    [(R1, "2026-12-02", "14087500"), (R2, "2026-12-03", "16837500")],
)
def test_build_khop_so_mong_doi_cua_fixture(run_id, date, total):
    hdfs = hdfs_with(*split_parts(fixture_rows(run_id)), run_id=run_id, date=date)
    manifest = build(hdfs, run_id)

    content = hdfs.data[f"{STAGING}/transactions.csv"]
    assert manifest == {
        "snapshot_id": SID,
        "run_id": run_id,
        "snapshot_cutoff": CUTOFF,
        "schema_version": 1,
        "row_count": 24,
        "total_amount_vnd": total,
        "checksum_sha256": hashlib.sha256(content).hexdigest(),
        "published_at": None,
    }
    assert json.loads(hdfs.data[f"{STAGING}/manifest.json"]) == manifest

    rows = staged(hdfs)
    assert list(rows[0]) == PUBLISHED_COLUMNS
    assert len({r["event_id"] for r in rows}) == len(rows) == 24
    assert sum(int(r["amount_vnd"]) for r in rows) == int(total)
    assert {(r["ingestion_date"], r["snapshot_id"], r["snapshot_cutoff"]) for r in rows} == {
        (date, SID, CUTOFF)
    }
    # Mọi cột accepted giữ nguyên văn (số 0 đầu của zip, merchant âm, ô rỗng)
    source = {r["event_id"]: r for r in fixture_rows(run_id)}
    for r in rows:
        assert {c: r[c] for c in ACCEPTED_COLUMNS} == {
            c: source[r["event_id"]][c] for c in ACCEPTED_COLUMNS
        }


def test_build_khong_phu_thuoc_cach_chia_part_file():
    rows = fixture_rows()
    a, b = hdfs_with(rows), hdfs_with(rows[10:][::-1], rows[:10])
    assert build(a) == build(b)


def test_build_chay_lai_cung_snapshot_id():
    hdfs = hdfs_with(fixture_rows())
    hdfs.data[f"{STAGING}/rac.csv"] = b"do dang"
    assert build(hdfs) == build(hdfs)
    assert f"{STAGING}/rac.csv" not in hdfs.data


@pytest.mark.parametrize("som_truoc", [True, False])
def test_build_trung_event_id_giu_ban_xu_ly_som_nhat(som_truoc):
    early = fixture_rows()[0]
    late = {**early, "processed_at": "2026-12-02T10:00:00+07:00", "amount_vnd": "999"}
    parts = [[early], [late]] if som_truoc else [[late], [early]]
    hdfs = hdfs_with(*parts)
    assert build(hdfs)["total_amount_vnd"] == early["amount_vnd"]


@pytest.mark.parametrize(
    ("processed_at", "expected"),
    [
        ("2026-12-02T10:30:00+07:00", 2),  # đúng cutoff vẫn lấy
        ("2026-12-02T10:30:01+07:00", 1),
        ("2026-12-02T03:30:01Z", 1),  # 10:30:01 giờ VN
    ],
)
def test_build_bo_dong_xu_ly_sau_cutoff(processed_at, expected):
    first, second = fixture_rows()[:2]
    hdfs = hdfs_with([first, {**second, "processed_at": processed_at}])
    assert build(hdfs, cutoff="2026-12-02T10:30:00+07:00")["row_count"] == expected


def test_build_doi_cutoff_sang_gio_viet_nam():
    # Airflow truyền data_interval_end theo UTC
    hdfs = hdfs_with(fixture_rows())
    assert build(hdfs, cutoff="2026-12-07T17:30:00+00:00")["snapshot_cutoff"] == CUTOFF


def test_build_giu_unicode_dau_phay_xuong_dong():
    city = 'Hà Nội, "Q.1"\r\nVN'
    hdfs = hdfs_with([{**fixture_rows()[0], "merchant_city": city}])
    build(hdfs)
    assert staged(hdfs)[0]["merchant_city"] == city


def test_build_bo_qua_part_file_rong():
    hdfs = hdfs_with(fixture_rows(), [])
    hdfs.data[p(f"run_id={R1}/ingestion_date=2026-12-02/part-00001.csv")] = b""
    assert build(hdfs)["row_count"] == 24


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"event_id": ""}, "thiếu event_id"),
        ({"run_id": R2}, "thuộc run_id"),
        ({"amount_vnd": "abc"}, "amount_vnd"),
        ({"amount_vnd": ""}, "amount_vnd"),
        ({"amount_vnd": "1.5"}, "amount_vnd"),
        ({"amount_vnd": "NaN"}, "amount_vnd"),
        ({"amount_vnd": "Infinity"}, "amount_vnd"),
        ({"processed_at": "2026-12-02T09:00:00"}, "múi giờ"),
        ({"processed_at": "2026-12-09T09:00:00+07:00"}, "không có giao dịch nào"),
    ],
)
def test_build_du_lieu_sai_thi_loi_va_khong_ghi_staging(change, message):
    hdfs = hdfs_with([{**fixture_rows()[0], **change}])
    with pytest.raises(ValueError, match=message):
        build(hdfs)
    assert not any(k.startswith(STAGING_DIR) for k in hdfs.data)


@pytest.mark.parametrize(
    ("content", "message"),
    [
        ("event_id,run_id\n1,2\n", "header"),
        (",".join(ACCEPTED_COLUMNS) + "\n1,2\n", "có 2 cột"),
    ],
)
def test_build_sai_schema(content, message):
    hdfs = MemHdfs({f"run_id={R1}/ingestion_date=2026-12-02/part-00000.csv": content})
    with pytest.raises(ValueError, match=message):
        build(hdfs)


def test_build_ghi_hong_thi_khong_co_manifest():
    hdfs = hdfs_with(fixture_rows())
    write = hdfs.write
    hdfs.write = lambda path, data, **kw: write(path, data[: data.rindex(b"\n", 0, -1) + 1], **kw)
    with pytest.raises(RuntimeError, match="đọc lại không khớp"):
        build(hdfs)
    assert f"{STAGING}/manifest.json" not in hdfs.data


@pytest.mark.parametrize("snapshot_id", ["", "..", "20261208", "20261208_003012/x"])
def test_build_snapshot_id_sai_dang(snapshot_id):
    hdfs = hdfs_with(fixture_rows())
    with pytest.raises(ValueError, match="snapshot_id"):
        build_snapshot(resolve_inputs(R1, CUTOFF, hdfs), snapshot_id, hdfs)


# ---------- publish (D4) ----------

SID2 = "20261209_003005"
SID3 = "20261210_003007"
PUB = PUBLISHED_DIR


def published(hdfs: MemHdfs) -> dict[str, bytes]:
    return {k[len(PUB) + 1:]: v for k, v in hdfs.data.items() if k.startswith(PUB + "/")}


def staged_hdfs() -> MemHdfs:
    """Staging của SID đã dựng xong từ 10 dòng đầu fixture."""
    hdfs = hdfs_with(fixture_rows()[:10])
    build(hdfs)
    return hdfs


def publish_second(hdfs: MemHdfs) -> dict:
    """Thêm phần còn lại của fixture rồi dựng staging SID2 (chưa công bố)."""
    hdfs.data[p(f"run_id={R1}/ingestion_date=2026-12-02/part-00001.csv")] = to_csv(
        fixture_rows()[10:]
    ).encode()
    return build_snapshot(resolve_inputs(R1, CUTOFF, hdfs), SID2, hdfs)


def test_publish_lan_dau():
    hdfs = staged_hdfs()
    staging_before = {k: v for k, v in hdfs.data.items() if k.startswith(STAGING)}
    manifest = publish(SID, hdfs)

    assert datetime.fromisoformat(manifest["published_at"]).utcoffset().total_seconds() == 7 * 3600
    assert manifest["row_count"] == 10
    files = published(hdfs)
    assert set(files) == {"transactions.csv", "manifest.json"}
    assert files["transactions.csv"] == staging_before[f"{STAGING}/transactions.csv"]
    assert json.loads(files["manifest.json"]) == manifest

    history = f"{SNAPSHOTS_DIR}/snapshot_id={SID}"
    assert hdfs.data[f"{history}/transactions.csv"] == files["transactions.csv"]
    assert json.loads(hdfs.data[f"{history}/manifest.json"]) == manifest
    # Staging giữ nguyên để retry được
    assert {k: v for k, v in hdfs.data.items() if k.startswith(STAGING)} == staging_before


def test_publish_lan_hai_giu_ban_truoc():
    hdfs = staged_hdfs()
    publish(SID, hdfs)
    old = published(hdfs)
    publish_second(hdfs)
    manifest = publish(SID2, hdfs)

    files = published(hdfs)
    assert set(files) == {
        "transactions.csv", "manifest.json", "transactions.prev.csv", "manifest.prev.json"
    }
    assert files["transactions.prev.csv"] == old["transactions.csv"]
    assert files["manifest.prev.json"] == old["manifest.json"]
    assert json.loads(files["manifest.json"]) == manifest
    assert manifest["row_count"] == 24 and manifest["snapshot_id"] == SID2
    assert f"{SNAPSHOTS_DIR}/snapshot_id={SID}/transactions.csv" in hdfs.data


def test_publish_chay_lai_cung_snapshot_id_khong_de_ban_truoc():
    hdfs = staged_hdfs()
    publish(SID, hdfs)
    publish_second(hdfs)
    first = publish(SID2, hdfs)
    before = published(hdfs)

    assert publish(SID2, hdfs) == first  # giữ published_at của lần công bố đầu
    assert published(hdfs) == before
    assert json.loads(before["manifest.prev.json"])["snapshot_id"] == SID


def test_publish_retry_sau_khi_chet_giua_2_lan_doi_ten():
    hdfs = staged_hdfs()
    publish(SID, hdfs)
    old = published(hdfs)
    publish_second(hdfs)

    # Tiến trình bị giết (SIGKILL) ngay trước khi đổi tên manifest: không chạy rollback
    rename = hdfs.rename

    def killed(src, dst):
        if dst == f"{PUB}/manifest.json" and src.endswith(".new"):
            raise SystemExit("bị giết")
        rename(src, dst)

    hdfs.rename = killed
    with pytest.raises(SystemExit):
        publish(SID2, hdfs)
    hdfs.rename = rename

    manifest = publish(SID2, hdfs)
    files = published(hdfs)
    assert set(files) == {
        "transactions.csv", "manifest.json", "transactions.prev.csv", "manifest.prev.json"
    }
    # Cặp *.prev.* vẫn là cùng bản SID, cặp công bố là SID2
    assert files["transactions.prev.csv"] == old["transactions.csv"]
    assert files["manifest.prev.json"] == old["manifest.json"]
    assert json.loads(files["manifest.json"]) == manifest
    assert manifest["snapshot_id"] == SID2


def test_publish_staging_chua_co_manifest():
    hdfs = staged_hdfs()
    publish(SID, hdfs)
    old = published(hdfs)
    publish_second(hdfs)
    del hdfs.data[f"{STAGING_DIR}/snapshot_id={SID2}/manifest.json"]
    with pytest.raises(FileNotFoundError, match="manifest.json"):
        publish(SID2, hdfs)
    assert published(hdfs) == old


def test_publish_staging_lech_manifest():
    hdfs = staged_hdfs()
    path = f"{STAGING}/transactions.csv"
    hdfs.data[path] = hdfs.data[path][: hdfs.data[path].rindex(b"\n", 0, -1) + 1]
    with pytest.raises(RuntimeError, match="không khớp manifest"):
        publish(SID, hdfs)
    assert published(hdfs) == {}
    assert not any(k.startswith(SNAPSHOTS_DIR) for k in hdfs.data)


def _fail_rename_to(hdfs: MemHdfs, target: str) -> None:
    rename = hdfs.rename

    def failing(src, dst):
        if dst == f"{PUB}/{target}" and src.endswith(".new"):
            raise HdfsError("mất kết nối")
        rename(src, dst)

    hdfs.rename = failing


def _corrupt_read_of(hdfs: MemHdfs, target: str) -> None:
    read = hdfs.read

    def corrupt(path):
        data = read(path).read()
        return io.BytesIO(data[: data.rindex(b"\n", 0, -1) + 1] if path == target else data)

    hdfs.read = corrupt


@pytest.mark.parametrize(
    ("fault", "error"),
    [
        (lambda h: _fail_rename_to(h, "transactions.csv"), HdfsError),
        (lambda h: _fail_rename_to(h, "manifest.json"), HdfsError),
        (lambda h: _corrupt_read_of(h, f"{PUB}/transactions.csv"), RuntimeError),
        (lambda h: _corrupt_read_of(h, f"{PUB}/_transactions.csv.new"), RuntimeError),
    ],
    ids=["rename-csv", "rename-manifest", "doc-lai-published", "doc-lai-ban-tam"],
)
def test_publish_loi_giua_chung_giu_ban_cu(fault, error):
    hdfs = staged_hdfs()
    publish(SID, hdfs)
    publish_second(hdfs)
    publish(SID2, hdfs)  # có sẵn cả *.prev.*
    old = published(hdfs)
    build_snapshot(resolve_inputs(R1, CUTOFF, hdfs), SID3, hdfs)
    fault(hdfs)
    with pytest.raises(error):
        publish(SID3, hdfs)
    after = published(hdfs)
    assert after["transactions.csv"] == old["transactions.csv"]
    assert after["manifest.json"] == old["manifest.json"]
    assert not any(k.startswith("_") for k in after)


def test_publish_loi_lan_dau_khong_de_lai_file():
    hdfs = staged_hdfs()
    _fail_rename_to(hdfs, "manifest.json")
    with pytest.raises(HdfsError):
        publish(SID, hdfs)
    assert published(hdfs) == {}


@pytest.mark.parametrize("snapshot_id", ["", "..", "20261208_003012/x"])
def test_publish_snapshot_id_sai_dang(snapshot_id):
    with pytest.raises(ValueError, match="snapshot_id"):
        publish(snapshot_id, staged_hdfs())
