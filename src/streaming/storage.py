"""Ghi CSV theo batch với thư mục staging và công bố bằng HDFS rename."""

from datetime import datetime
from urllib.parse import quote
from zoneinfo import ZoneInfo

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.alerts import is_alerting_enabled, notify_fraud_batch
from common.config import settings
from common.schemas import ACCEPTED_COLUMNS, FRAUD_COLUMNS, REJECTED_COLUMNS
from streaming.exchange_rate import enrich_accepted, read_fx_rates


def publish_csv(frame: DataFrame, path: str, columns: list[str]) -> bool:
    """Một batch/partition có một thư mục đích ổn định để retry không ghi thêm.

    Trả về True nếu vừa công bố mới, False nếu batch đã tồn tại (retry idempotent).
    """
    spark = frame.sparkSession
    target = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = target.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(target):
        return False
    staging = spark._jvm.org.apache.hadoop.fs.Path(path + ".staging")
    if fs.exists(staging):
        fs.delete(staging, True)
    # Gom 1 part-file cho mỗi (nhánh, run_id, ingestion_date, batch_id) để giảm small files.
    frame.select(*columns).coalesce(1).write.mode("error").option("header", True).option(
        "escape", '"'
    ).csv(staging.toString())
    if not fs.rename(staging, target):
        raise RuntimeError(f"Không công bố được batch CSV tại {path}")
    return True


def write_batch(batch: DataFrame, batch_id: int) -> None:
    if batch.isEmpty():
        return
    # Giữ thời điểm của lần thử đầu để retry qua ngày vẫn dùng cùng partition.
    spark = batch.sparkSession
    timestamp_path = spark._jvm.org.apache.hadoop.fs.Path(
        settings.hdfs_path("checkpoints", "transactions_v1", "batch_times", str(batch_id))
    )
    fs = timestamp_path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(timestamp_path):
        fs.mkdirs(timestamp_path.getParent())
        output = fs.create(timestamp_path, False)
        try:
            output.writeUTF(datetime.now(ZoneInfo(settings.timezone)).isoformat(timespec="seconds"))
        finally:
            output.close()
    stream = fs.open(timestamp_path)
    try:
        processed_at = stream.readUTF()
    finally:
        stream.close()

    prepared = batch.withColumn(
        "processed_at", F.lit(processed_at)
    ).withColumn("ingestion_date", F.substring("processed_at", 1, 10)).persist()
    try:
        prepared.count()
        accepted = prepared.where(F.col("status") == "ACCEPTED")
        if not accepted.isEmpty():
            rates = read_fx_rates(batch.sparkSession, settings.hdfs_path("reference", "fx_rates"))
            accepted = enrich_accepted(accepted, rates).withColumn(
                "transaction_date_display",
                F.date_format(F.col("transaction_date").cast("date"), "dd/MM/yyyy"),
            )

        rejected = (
            prepared.where(~F.col("status").isin("ACCEPTED", "FRAUD"))
            .withColumn("reason_code", F.col("status"))
            .withColumn("reason_detail", F.concat(F.lit("Phân loại Spark: "), F.col("status")))
        )
        fraud = prepared.where(F.col("status") == "FRAUD")
        outputs = [
            (accepted, ("processed", "accepted"), ACCEPTED_COLUMNS),
            (fraud, ("audit", "fraud"), FRAUD_COLUMNS),
            (rejected, ("audit", "rejected"), REJECTED_COLUMNS),
        ]
        fraud_newly_published = False
        for frame, parts, columns in outputs:
            for partition in frame.select("run_id", "ingestion_date").distinct().collect():
                # URL-encode giá trị để dữ liệu không tạo thêm cấp thư mục.
                run = partition.run_id
                run_path = quote(run, safe="") if run is not None else "__HIVE_DEFAULT_PARTITION__"
                rows = frame.where(
                    F.col("run_id").eqNullSafe(run)
                    & (F.col("ingestion_date") == partition.ingestion_date)
                )
                path = settings.hdfs_path(
                    *parts, f"run_id={run_path}", f"ingestion_date={partition.ingestion_date}",
                    f"batch_id={batch_id}",
                )
                published = publish_csv(rows, path, columns)
                if published and parts == ("audit", "fraud"):
                    fraud_newly_published = True

        # Chỉ bắn cảnh báo gian lận tức thì khi batch fraud vừa công bố mới và bật cấu hình.
        if fraud_newly_published and is_alerting_enabled(settings):
            alert_cols = [
                "event_id",
                "run_id",
                "user_id",
                "card_id",
                "amount_usd",
                "use_chip",
                "merchant_name",
                "transaction_date",
                "transaction_time",
            ]
            total_fraud = fraud.count()
            sample_rows = [row.asDict() for row in fraud.select(*alert_cols).limit(50).collect()]
            notify_fraud_batch(
                sample_rows, batch_id=batch_id, total_count=total_fraud, cfg=settings
            )
    finally:
        prepared.unpersist()
