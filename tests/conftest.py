"""Cấu hình pytest dùng chung.

Quy ước: test của khối Spark (cần pyspark/Java) đặt trong tests/test_streaming*.py.
  - make test        container tools (không có pyspark/Java): tự bỏ qua test_streaming*.py
  - make test-spark  trong spark-master: chỉ chạy test_streaming*.py
"""

from __future__ import annotations

import importlib.util

import pytest

# Container tools không có pyspark: không thu thập file test Spark
# (import pyspark ở đầu file sẽ lỗi).
collect_ignore_glob = [] if importlib.util.find_spec("pyspark") else ["test_streaming*.py"]


@pytest.fixture(autouse=True)
def _block_live_alerts_in_pytest(monkeypatch):
    """Chặn gửi tin nhắn Zalo/Webhook thật khi chạy pytest trên máy có .env thật."""

    def _blocked_urlopen(req, timeout=0):
        raise RuntimeError("Live alert network call blocked inside pytest")

    monkeypatch.setattr("common.alerts._default_urlopen", _blocked_urlopen)


@pytest.fixture(scope="session")
def spark():
    """SparkSession local cho unit test, không đụng cụm Spark và HDFS."""
    pyspark_sql = pytest.importorskip("pyspark.sql")

    session = (
        pyspark_sql.SparkSession.builder.master("local[2]")  # ghi đè spark-defaults.conf
        .appName("pytest")
        .config("spark.hadoop.fs.defaultFS", "file:///")  # đường dẫn không scheme là file local
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
