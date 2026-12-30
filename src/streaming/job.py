"""Đọc giao dịch từ Kafka, phân loại, quy đổi VND và ghi phân vùng lên HDFS."""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common.config import settings
from streaming.classification import classify_messages
from streaming.storage import write_batch

logger = logging.getLogger("streaming.job")

_IMMEDIATE_TRIGGERS = {"", "0", "0s", "0 sec", "0 secs", "0 second", "0 seconds"}


def resolve_trigger_kwargs(interval: str | None) -> dict[str, str]:
    """Chuyển cấu hình SPARK_TRIGGER_INTERVAL thành tham số cho writeStream.trigger().

    - Rỗng / "0 seconds": không ép khoảng chờ (xử lý tức thì khi demo).
    - Chuỗi hợp lệ (VD: "30 seconds"): gom micro-batch theo chu kỳ để giảm small files trên HDFS.
    """
    if interval is None:
        return {}
    cleaned = " ".join(interval.strip().split())
    if cleaned.lower() in _IMMEDIATE_TRIGGERS:
        return {}
    return {"processingTime": cleaned}


def main() -> None:
    spark = SparkSession.builder.appName("Credit Card HDFS Pipeline").getOrCreate()
    try:
        messages = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
            .option("subscribe", settings.kafka_topic)
            .option("startingOffsets", "latest")
            .load()
        )
        raw = messages.select(
            F.col("value").cast("string").alias("raw_value"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        events = classify_messages(raw)

        writer = (
            events.writeStream.foreachBatch(write_batch)
            .outputMode("append")
            .option("checkpointLocation", settings.hdfs_path("checkpoints", "transactions_v1"))
        )
        trigger_kwargs = resolve_trigger_kwargs(settings.spark_trigger_interval)
        if trigger_kwargs:
            logger.info("Bật Spark micro-batch trigger: %s", trigger_kwargs)
            writer = writer.trigger(**trigger_kwargs)

        query = writer.start()
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
