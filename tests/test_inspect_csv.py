from __future__ import annotations

from pathlib import Path

import pytest

from common.schemas import SOURCE_COLUMNS
from scripts.inspect_csv import inspect_csv_file

ROOT_DIR = Path(__file__).resolve().parents[1]


def test_inspect_sample_csv() -> None:
    sample_path = ROOT_DIR / "data" / "samples" / "transactions_sample.csv"
    summary = inspect_csv_file(sample_path)

    assert summary.total_rows == 24
    assert summary.bad_column_rows == []
    assert summary.users == {"0": 24}
    assert summary.user_cards == {"0_0": 24}
    assert summary.online_city_rows == 1
    assert summary.errors_non_empty_rows == 1
    assert summary.spark_expected["ACCEPTED"] == 23
    assert summary.spark_expected["SOURCE_ERROR"] == 1
    assert summary.spark_expected["FRAUD"] == 0


def test_inspect_csv_handles_negative_comma_errors_and_bad_cols(tmp_path: Path) -> None:
    csv_file = tmp_path / "custom.csv"
    lines = [
        ",".join(SOURCE_COLUMNS),
        "0,1,2020,1,15,08:30,$-99.00,Swipe Transaction,-123,Boston,MA,2110.0,5541,,No",
        '0,2,2020,1,16,09:00,$50.00,Chip,456,ONLINE,,,4900,"Bad PIN,Technical Glitch",No',
        "0,3,2020,1,17,10:00,$10.00,Swipe Transaction,789,Rome,Italy,,5812,,Yes",
        "broken,row,only,four",
    ]
    csv_file.write_text("\n".join(lines) + "\n", encoding="utf-8")

    summary = inspect_csv_file(csv_file)

    assert summary.total_rows == 4
    assert summary.bad_column_rows == [(4, 4)]
    assert summary.negative_amount_rows == 1
    assert summary.negative_accepted_rows == 1
    assert summary.errors_with_comma_rows == 1
    assert summary.foreign_states == {"Italy": 1}
    assert summary.short_zip_rows == 1
    assert summary.spark_expected["ACCEPTED"] == 1
    assert summary.spark_expected["SOURCE_ERROR"] == 1
    assert summary.spark_expected["FRAUD"] == 1
    assert summary.accepted_amount_usd == "-99.00"


def test_inspect_csv_rejects_bad_header(tmp_path: Path) -> None:
    csv_file = tmp_path / "bad_header.csv"
    csv_file.write_text("col1,col2\n1,2\n", encoding="utf-8")

    with pytest.raises(ValueError, match="Header không khớp"):
        inspect_csv_file(csv_file)


def _write_rows(path: Path, data_rows: list[str], *, bom: bool = False) -> Path:
    text = "\n".join([",".join(SOURCE_COLUMNS), *data_rows]) + "\n"
    path.write_text(("\ufeff" if bom else "") + text, encoding="utf-8")
    return path


def _row(time: str = "08:30", amount: str = "$10.00", day: str = "15", fraud: str = "No") -> str:
    return f"0,1,2020,1,{day},{time},{amount},Swipe,123,Boston,MA,02110.0,5541,,{fraud}"


def test_inspect_csv_matches_producer_normalization(tmp_path: Path) -> None:
    # Spark nhận giá trị đã qua producer, nên script phải phân loại trên giá trị đó
    csv_file = _write_rows(
        tmp_path / "norm.csv",
        [
            _row(time="6:21"),  # producer đổi thành 06:21:00 -> hợp lệ
            _row(amount="$1e3"),  # producer gửi nguyên văn -> INVALID_AMOUNT
            _row(amount="NaN"),  # không được làm script crash
            _row(day="30", time="08:30").replace("2020,1,", "2020,2,"),  # 2020-02-30
            _row(time="25:99"),
            _row(fraud="Maybe"),
        ],
    )

    summary = inspect_csv_file(csv_file)

    assert summary.spark_expected == {
        "ACCEPTED": 1,
        "FRAUD": 0,
        "SOURCE_ERROR": 0,
        "INVALID_SCHEMA": 1,
        "INVALID_DATE": 2,
        "INVALID_AMOUNT": 2,
    }


def test_inspect_csv_accepts_utf8_bom(tmp_path: Path) -> None:
    csv_file = _write_rows(tmp_path / "bom.csv", [_row()], bom=True)
    assert inspect_csv_file(csv_file).total_rows == 1


def test_inspect_csv_source_file_id_matches_producer() -> None:
    sample_path = ROOT_DIR / "data" / "samples" / "transactions_sample.csv"
    assert inspect_csv_file(sample_path).source_file_id == "b8919c67ab24ebae"
