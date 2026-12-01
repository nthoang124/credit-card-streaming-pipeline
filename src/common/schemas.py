"""Hợp đồng dữ liệu (schema_version = 1). Nguồn chuẩn: docs/PROJECT.md mục 5–8.

Đổi schema ở đây phải được A, B, C, D rà soát.
"""

from __future__ import annotations

SCHEMA_VERSION = 1

# Header CSV nguồn (đề bài)
SOURCE_COLUMNS = [
    "User", "Card", "Year", "Month", "Day", "Time", "Amount", "Use Chip",
    "Merchant Name", "Merchant City", "Merchant State", "Zip", "MCC", "Errors?", "Is Fraud?",
]

# Sự kiện Kafka (mục 6) – tên trường và kiểu logic
EVENT_FIELDS: dict[str, str] = {
    "schema_version": "integer",
    "event_id": "string",
    "run_id": "string",
    "source_file_id": "string",
    "source_row_number": "integer",
    "read_at": "timestamp",          # ISO 8601, offset +07:00
    "fx_date": "date",               # YYYY-MM-DD, ngày của read_at tại Asia/Ho_Chi_Minh
    "transaction_date": "date",      # ngày giao dịch gốc
    "transaction_time": "string",    # HH:mm:ss
    "user_id": "string",
    "card_id": "string",
    "amount_usd": "string",          # chuỗi thập phân
    "use_chip": "string",
    "merchant_name": "string",
    "merchant_city": "string",
    "merchant_state": "string",
    "zip": "string",
    "mcc": "string",
    "errors": "string",
    "is_fraud": "boolean",
}

# CSV giao dịch thành công trên HDFS (mục 8), đúng thứ tự cột xuất
ACCEPTED_COLUMNS = [
    "event_id", "run_id", "source_file_id", "source_row_number",
    "user_id", "card_id",
    "transaction_date", "transaction_date_display", "transaction_time",
    "read_at", "processed_at", "fx_date",
    "merchant_name", "merchant_city", "merchant_state", "zip", "mcc", "use_chip",
    "amount_usd", "fx_rate", "amount_vnd", "fx_source", "fx_rate_type",
]

# CSV giao dịch lỗi (DATA_CONTRACT mục 3.5). Cột nghiệp vụ đều là string, có thể null.
REJECTED_COLUMNS = [
    "event_id", "run_id", "reason_code", "reason_detail", "raw_value",
    "user_id", "card_id", "merchant_name", "merchant_city",
    "transaction_date", "transaction_time", "amount_usd", "errors",
    "processed_at",
]

# CSV giao dịch gian lận (DATA_CONTRACT mục 3.6)
FRAUD_COLUMNS = [
    "event_id", "run_id", "user_id", "card_id",
    "transaction_date", "transaction_time",
    "merchant_name", "merchant_city", "merchant_state", "mcc",
    "amount_usd", "errors", "is_fraud", "processed_at",
]

# File công bố cho Power BI (DATA_CONTRACT mục 3.7): accepted + 3 cột của snapshot
PUBLISHED_COLUMNS = ACCEPTED_COLUMNS + ["ingestion_date", "snapshot_id", "snapshot_cutoff"]

# Bản ghi tỷ giá (mục 7)
FX_RATE_COLUMNS = [
    "fx_date", "base_currency", "quote_currency", "rate_type", "rate",
    "source", "retrieval_method", "fetched_at", "source_published_at", "source_reference",
]

REASON_CODES = ["INVALID_SCHEMA", "INVALID_DATE", "INVALID_AMOUNT", "SOURCE_ERROR", "FRAUD"]


def event_spark_schema():
    """StructType cho value JSON trong Kafka. Import pyspark trễ để module dùng được ngoài Spark."""
    from pyspark.sql import types as T

    mapping = {
        "integer": T.IntegerType(),
        "string": T.StringType(),
        "boolean": T.BooleanType(),
        # Nhận dạng chuỗi rồi ép kiểu trong job để kiểm soát lỗi định dạng
        "timestamp": T.StringType(),
        "date": T.StringType(),
    }
    return T.StructType(
        [T.StructField(name, mapping[kind], True) for name, kind in EVENT_FIELDS.items()]
    )
