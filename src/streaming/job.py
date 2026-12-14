"""Đọc giao dịch từ Kafka và hiển thị kết quả phân loại trên console."""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common.config import settings
from streaming.classification import classify_messages
from streaming.storage import write_batch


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

        query = (
            events.writeStream.foreachBatch(write_batch)
            .outputMode("append")
            .option("checkpointLocation", settings.hdfs_path("checkpoints", "transactions_v1"))
            .start()
        )
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
