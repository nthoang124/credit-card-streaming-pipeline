"""Đọc giao dịch từ Kafka và hiển thị sự kiện đã parse trên console."""

from pyspark.sql import SparkSession, functions as F

from common.config import settings
from common.schemas import event_spark_schema


def main() -> None:
    spark = SparkSession.builder.appName("Credit Card Kafka Console").getOrCreate()
    try:
        messages = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
            .option("subscribe", settings.kafka_topic)
            .option("startingOffsets", "latest")
            .load()
        )
        # Giữ chuỗi gốc (cho nhánh rejected) và vị trí trong Kafka (để truy vết message)
        raw = messages.select(
            F.col("value").cast("string").alias("raw_value"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        events = raw.select(
            F.from_json(F.col("raw_value"), event_spark_schema()).alias("event"),
            "raw_value",
            "kafka_partition",
            "kafka_offset",
        ).select("event.*", "raw_value", "kafka_partition", "kafka_offset")

        query = (
            events.writeStream.format("console")
            .outputMode("append")
            .option("truncate", "false")
            .option("checkpointLocation", settings.hdfs_path("checkpoints", "kafka_console_v1"))
            .start()
        )
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
