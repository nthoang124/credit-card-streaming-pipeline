"""Phân loại giao dịch trước khi quy đổi tiền và ghi HDFS."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.schemas import SCHEMA_VERSION, event_spark_schema

REQUIRED_TEXT_FIELDS = (
    "event_id",
    "run_id",
    "source_file_id",
    "read_at",
    "fx_date",
    "transaction_date",
    "transaction_time",
    "user_id",
    "card_id",
    "amount_usd",
    "merchant_name",
)


def parse_messages(messages: DataFrame) -> DataFrame:
    """Chuyển dữ liệu JSON thành các cột dữ liệu giao dịch."""

    schema = event_spark_schema().add(
        "_corrupt_record", T.StringType()
    )

    json_options = {
        "columnNameOfCorruptRecord": "_corrupt_record",
        "allowSingleQuotes": "false",
        "allowNonNumericNumbers": "false",
    }

    events = messages.withColumn(
        "event",
        F.from_json("raw_value", schema, json_options)
    )

    return events.select("*", "event.*").drop("event")


def check_invalid_schema():
    """Kiểm tra cấu trúc và các trường dữ liệu bắt buộc."""

    invalid_schema = (
        F.col("_corrupt_record").isNotNull()
        | ~F.col("schema_version").eqNullSafe(SCHEMA_VERSION)
        | F.col("source_row_number").isNull()
        | (F.col("source_row_number") < 1)
        | F.col("is_fraud").isNull()
    )

    # Kiểm tra các trường văn bản bắt buộc
    for field in REQUIRED_TEXT_FIELDS:
        field_value = F.coalesce(
            F.trim(F.col(field)),
            F.lit("")
        )

        invalid_schema = invalid_schema | (field_value == "")

    return invalid_schema


def check_invalid_date():
    """Kiểm tra ngày và thời gian giao dịch."""

    date_format = r"^\d{4}-\d{2}-\d{2}$"
    time_format = r"^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d$"

    invalid_date_format = (
        ~F.col("transaction_date").rlike(date_format)
    )

    invalid_date_value = (
        F.expr("try_cast(transaction_date AS DATE)").isNull()
    )

    invalid_time_format = (
        ~F.col("transaction_time").rlike(time_format)
    )

    return (
        invalid_date_format
        | invalid_date_value
        | invalid_time_format
    )


def check_invalid_amount():
    """Kiểm tra số tiền giao dịch."""

    amount_format = r"^[+-]?[0-9]+(?:\.[0-9]{1,2})?$"

    invalid_format = (
        ~F.col("amount_usd").rlike(amount_format)
    )

    invalid_value = (
        F.expr("try_cast(amount_usd AS DECIMAL(20,2))").isNull()
    )

    return invalid_format | invalid_value


def classify_messages(messages: DataFrame) -> DataFrame:
    """Phân loại giao dịch và giữ lại dữ liệu gốc để đối soát."""

    # Bước 1: Chuyển JSON thành dữ liệu giao dịch
    events = parse_messages(messages)

    # Bước 2: Xây dựng các điều kiện kiểm tra
    invalid_schema = check_invalid_schema()
    invalid_date = check_invalid_date()
    invalid_amount = check_invalid_amount()

    is_fraud = F.col("is_fraud")
    has_source_error = F.length(F.trim(F.col("errors"))) > 0

    # Bước 3: Phân loại giao dịch theo thứ tự ưu tiên
    status = (
        F.when(invalid_schema, "INVALID_SCHEMA")
        .when(invalid_date, "INVALID_DATE")
        .when(invalid_amount, "INVALID_AMOUNT")
        .when(is_fraud, "FRAUD")
        .when(has_source_error, "SOURCE_ERROR")
        .otherwise("ACCEPTED")
    )

    # Bước 4: Thêm trạng thái và loại bỏ cột kiểm tra tạm
    return (
        events
        .withColumn("status", status)
        .drop("_corrupt_record")
    )