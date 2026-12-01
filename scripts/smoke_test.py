"""Kiểm tra nhanh hạ tầng từ trong mạng Docker (chạy được trên mọi máy có Docker).

    docker compose run --rm tools python scripts/smoke_test.py      # hoặc: make smoke

Kiểm tra lần lượt, không dừng ở lỗi đầu tiên:
  1. Kafka: topic chính tồn tại
  2. Kafka: gửi và đọc lại 1 message trên topic riêng _smoke
  3. WebHDFS: ghi, đọc, xóa 1 file (đi qua redirect sang datanode:9864)
  4. Spark: master có worker ALIVE
  5. Airflow: scheduler healthy

Không kiểm tra được việc Power BI (ngoài Docker) đọc WebHDFS;
việc đó cần file hosts trên máy Windows.
"""

from __future__ import annotations

import os
import sys
import time
import uuid
from collections.abc import Callable

import requests
from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from hdfs import InsecureClient

from common.config import settings

SMOKE_TOPIC = "_smoke"
SPARK_UI = os.getenv("SPARK_MASTER_UI_URL", "http://spark-master:8080")
AIRFLOW_URL = os.getenv("AIRFLOW_URL", "http://airflow:8080")


def check_topic() -> str:
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    topics = admin.list_topics(timeout=10).topics
    if settings.kafka_topic not in topics:
        raise RuntimeError(f"chưa có topic {settings.kafka_topic}, chạy: make init")
    partitions = len(topics[settings.kafka_topic].partitions)
    return f"topic {settings.kafka_topic} tồn tại ({partitions} partition)"


def check_kafka_roundtrip() -> str:
    conf = {"bootstrap.servers": settings.kafka_bootstrap}
    admin = AdminClient(conf)
    if SMOKE_TOPIC not in admin.list_topics(timeout=10).topics:
        fut = admin.create_topics([NewTopic(SMOKE_TOPIC, num_partitions=1, replication_factor=1)])
        try:
            fut[SMOKE_TOPIC].result(timeout=10)
        except KafkaException as e:  # topic vừa được tạo ở lần chạy song song
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                raise

    msg = f"smoke-{uuid.uuid4().hex}"
    producer = Producer(conf)
    producer.produce(SMOKE_TOPIC, msg.encode())
    if producer.flush(10) != 0:
        raise RuntimeError("không gửi được message")

    consumer = Consumer(
        {**conf, "group.id": f"smoke-{uuid.uuid4().hex}", "auto.offset.reset": "earliest"}
    )
    consumer.subscribe([SMOKE_TOPIC])
    try:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            m = consumer.poll(1.0)
            if m is not None and not m.error() and m.value() == msg.encode():
                return f"gửi/nhận message qua {settings.kafka_bootstrap}"
    finally:
        consumer.close()
    raise RuntimeError("không đọc lại được message trong 20 giây")


def check_webhdfs() -> str:
    client = InsecureClient(settings.webhdfs_url, user=settings.hdfs_user)
    path = settings.hdfs_path("reports", "staging", "_smoke.txt")
    content = f"smoke-{uuid.uuid4().hex}"
    client.write(path, data=content, overwrite=True, encoding="utf-8")
    with client.read(path, encoding="utf-8") as reader:
        got = reader.read()
    client.delete(path)
    if got != content:
        raise RuntimeError(f"nội dung đọc lại sai: {got!r}")
    return f"ghi/đọc/xóa {path} qua {settings.webhdfs_url}"


def check_spark() -> str:
    data = requests.get(f"{SPARK_UI}/json/", timeout=10).json()
    alive = sum(w["state"] == "ALIVE" for w in data["workers"])
    if alive == 0:
        raise RuntimeError("Spark master chưa có worker ALIVE")
    return f"{alive} worker ALIVE"


def check_airflow() -> str:
    health = requests.get(f"{AIRFLOW_URL}/health", timeout=10).json()
    status = health["scheduler"]["status"]
    if status != "healthy":
        raise RuntimeError(f"scheduler: {status}")
    return "scheduler healthy"


CHECKS: list[tuple[str, Callable[[], str]]] = [
    ("Kafka topic", check_topic),
    ("Kafka gửi/nhận", check_kafka_roundtrip),
    ("WebHDFS", check_webhdfs),
    ("Spark", check_spark),
    ("Airflow", check_airflow),
]


def main() -> int:
    failed = 0
    for i, (name, check) in enumerate(CHECKS, 1):
        print(f"[{i}] {name}")
        try:
            print(f"  OK   {check()}")
        except Exception as e:  # noqa: BLE001 - in lỗi rồi kiểm tra tiếp
            failed += 1
            print(f"  FAIL {type(e).__name__}: {e}")
    print("Smoke test PASSED" if failed == 0 else f"Smoke test FAILED ({failed}/{len(CHECKS)})")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
