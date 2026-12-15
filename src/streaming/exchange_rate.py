"""Chọn tỷ giá theo ngày đọc và quy đổi giao dịch hợp lệ."""

from decimal import ROUND_HALF_UP, Decimal, localcontext

from pyspark.sql import (
    DataFrame,
    SparkSession,
    Window,
)
from pyspark.sql import (
    functions as F,
)
from pyspark.sql import (
    types as T,
)

from common.schemas import FX_RATE_COLUMNS


def read_fx_rates(spark: SparkSession, path: str) -> DataFrame:
    """Đọc các file tỷ giá từ đường dẫn được cung cấp."""

    schema = T.StructType([
        T.StructField(name, T.StringType())
        for name in FX_RATE_COLUMNS
    ])

    return (
        spark.read
        .schema(schema)
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "rate.json")
        .json(path)
    )


@F.udf(T.DecimalType(24, 0))
def to_vnd(
    amount_usd: str | None,
    fx_rate: Decimal | None,
) -> Decimal | None:
    """Quy đổi số tiền USD sang VND và làm tròn đến đơn vị đồng."""

    if amount_usd is None or fx_rate is None:
        return None

    # Đảm bảo độ chính xác trước khi làm tròn
    with localcontext() as context:
        context.prec = 40

        amount_vnd = Decimal(amount_usd) * fx_rate

        return amount_vnd.quantize(
            Decimal("1"),
            rounding=ROUND_HALF_UP,
        )


def filter_daily_rates(rates: DataFrame) -> DataFrame:
    """Lọc tỷ giá mua chuyển khoản USD/VND của Vietcombank."""

    is_usd = F.col("base_currency") == "USD"
    is_vnd = F.col("quote_currency") == "VND"
    is_vietcombank = F.col("source") == "vietcombank"
    is_buy_transfer = F.col("rate_type") == "buy_transfer"

    filtered_rates = rates.where(
        is_usd
        & is_vnd
        & is_vietcombank
        & is_buy_transfer
    )

    daily_rates = filtered_rates.select(
        F.expr("try_cast(fx_date AS DATE)").alias("rate_date"),
        F.expr("try_cast(rate AS DECIMAL(20,6))").alias("fx_rate"),
        F.col("source").alias("fx_source"),
        F.col("rate_type").alias("fx_rate_type"),
    )

    # Loại bỏ tỷ giá không hợp lệ và dữ liệu trùng lặp
    return (
        daily_rates
        .where(
            F.col("rate_date").isNotNull()
            & (F.col("fx_rate") > 0)
        )
        .distinct()
    )


def validate_daily_rates(daily_rates: DataFrame) -> None:
    """Đảm bảo mỗi ngày chỉ có một tỷ giá hợp lệ."""

    duplicate_rates = (
        daily_rates
        .groupBy("rate_date")
        .count()
        .where("count > 1")
        .take(1)
    )

    if duplicate_rates:
        raise ValueError(
            "Có nhiều tỷ giá mua chuyển khoản "
            "Vietcombank cho cùng ngày"
        )


def create_rate_intervals(daily_rates: DataFrame) -> DataFrame:
    """Xác định khoảng thời gian áp dụng của mỗi tỷ giá."""

    date_window = Window.orderBy("rate_date")

    return daily_rates.withColumn(
        "next_rate_date",
        F.lead("rate_date").over(date_window),
    )


def match_fx_rates(
    accepted: DataFrame,
    rate_intervals: DataFrame,
) -> DataFrame:
    """Tìm tỷ giá gần nhất không vượt quá ngày đọc giao dịch."""

    read_date = F.expr("try_cast(fx_date AS DATE)")

    after_rate_date = read_date >= F.col("rate_date")

    before_next_rate = (
        F.col("next_rate_date").isNull()
        | (read_date < F.col("next_rate_date"))
    )

    join_condition = after_rate_date & before_next_rate

    return accepted.join(
        F.broadcast(rate_intervals),
        join_condition,
        "left",
    )


def validate_matched_rates(matched: DataFrame) -> None:
    """Kiểm tra mọi giao dịch đều tìm được tỷ giá phù hợp."""

    missing_rates = (
        matched
        .where(F.col("rate_date").isNull())
        .select("event_id", "fx_date")
        .take(1)
    )

    if missing_rates:
        event = missing_rates[0]

        raise ValueError(
            "Không có tỷ giá Vietcombank đủ điều kiện "
            f"cho event_id={event.event_id}, "
            f"fx_date={event.fx_date}"
        )


def enrich_accepted(
    accepted: DataFrame,
    rates: DataFrame,
) -> DataFrame:
    """Bổ sung tỷ giá và quy đổi các giao dịch hợp lệ sang VND."""

    # Bước 1: Lọc tỷ giá hợp lệ
    daily_rates = filter_daily_rates(rates)

    # Bước 2: Kiểm tra tỷ giá trùng ngày
    validate_daily_rates(daily_rates)

    # Bước 3: Xác định khoảng thời gian áp dụng tỷ giá
    rate_intervals = create_rate_intervals(daily_rates)

    # Bước 4: Ghép giao dịch với tỷ giá phù hợp
    matched = match_fx_rates(accepted, rate_intervals)

    # Bước 5: Kiểm tra giao dịch thiếu tỷ giá
    validate_matched_rates(matched)

    # Bước 6: Quy đổi USD sang VND và hoàn thiện dữ liệu
    return (
        matched
        .withColumn("amount_vnd", to_vnd("amount_usd", "fx_rate"))
        .withColumn("fx_date", F.col("rate_date").cast("string"))
        .drop("rate_date", "next_rate_date")
    )