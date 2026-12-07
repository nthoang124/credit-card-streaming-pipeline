"""Đọc giao dịch từ Kafka và hiển thị kết quả phân loại trên console."""

from pyspark.sql import DataFrame, SparkSession, functions as F

from common.config import settings
from streaming.classification import classify_messages
from streaming.exchange_rate import enrich_accepted, read_fx_rates


def show_batch(batch: DataFrame, batch_id: int) -> None:
    accepted = batch.where(F.col("status") == "ACCEPTED")
    if accepted.isEmpty():
        results = batch
    else:
        rates = read_fx_rates(batch.sparkSession, settings.hdfs_path("reference", "fx_rates"))
        converted = enrich_accepted(accepted, rates)
        results = converted.unionByName(
            batch.where(F.col("status") != "ACCEPTED"), allowMissingColumns=True
        )
    print(f"Batch: {batch_id}")
    results.show(truncate=False)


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
        raw = messages.select(
            F.col("value").cast("string").alias("raw_value"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        events = classify_messages(raw)

        query = (
            events.writeStream.foreachBatch(show_batch)
            .outputMode("append")
            .option("checkpointLocation", settings.hdfs_path("checkpoints", "kafka_fx_console_v1"))
            .start()
        )
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
