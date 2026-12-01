"""Lấy tỷ giá USD/VND Vietcombank lúc 00:05 mỗi ngày (Asia/Ho_Chi_Minh)."""

from __future__ import annotations

import pendulum
from airflow.decorators import dag, task


@dag(
    dag_id="fx_rate_daily",
    schedule="5 0 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": pendulum.duration(minutes=5)},
    tags=["credit_card"],
)
def fx_rate_daily():
    @task
    def fetch_fx_rate() -> dict:
        from exchange_rate.service import get_or_fetch

        # Nguồn chỉ trả tỷ giá hiện tại, nên fx_date = ngày lúc task chạy (Asia/Ho_Chi_Minh),
        # không dùng ds/data_interval (ds của lịch daily là ngày hôm trước).
        return get_or_fetch()

    fetch_fx_rate()


fx_rate_daily()
