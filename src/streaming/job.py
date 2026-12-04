"""Đọc giao dịch từ Kafka và hiển thị kết quả phân loại trên console."""

from pyspark.sql import SparkSession, functions as F

from common.config import settings
from streaming.classification import classify_messages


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
        events = classify_messages(messages.select(F.col("value").cast("string").alias("raw_value")))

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
