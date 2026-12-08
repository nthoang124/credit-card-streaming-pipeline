"""Test export.snapshot.resolve_inputs với HDFS giả (không cần cụm)."""

from __future__ import annotations

import pytest
from hdfs.util import HdfsError

from export.snapshot import ACCEPTED_DIR, resolve_inputs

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
