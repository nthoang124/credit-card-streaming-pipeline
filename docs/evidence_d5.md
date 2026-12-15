# D5 · Chạy 2 DAG và hai snapshot liên tiếp

Ngày chạy: 14/12/2026, trên stack Docker thật (`docker compose up -d --build`, smoke test PASSED). Dữ liệu là `data/samples/transactions_sample.csv` (24 dòng), `run_id = run_20261214_d5`.

## Trình tự

1. `python -m exchange_rate.service` lấy tỷ giá qua API: `fx_date=2026-12-14`, `rate=25800.00`, `retrieval_method=api`.
2. `spark-submit streaming/job.py` (checkpoint `hdfs://namenode:8020/credit_card/checkpoints/transactions_v1`).
3. Producer `RUN_ID=run_20261214_d5`: `rows_read=24 events_sent=24 rows_skipped=0`.
4. Trigger tay `report_snapshot_daily` 2 lần với `{"run_id": "run_20261214_d5"}`.

## Kết quả hai lần chạy

| Lần | dag_run | Trạng thái | snapshot_id | snapshot_cutoff | row_count | total_amount_vnd |
|---|---|---|---|---|---:|---:|
| 1 | `manual__2026-12-14T16:01:10+00:00` | success | `20261214_230114` | 2026-12-14T23:01:10+07:00 | 23 | 45.199.536 |
| 2 | `manual__2026-12-14T16:01:27+00:00` | success | `20261214_230133` | 2026-12-14T23:01:27+07:00 | 23 | 45.199.536 |

- Hai `snapshot_id` khác nhau, đều có trong `/credit_card/reports/snapshots/`.
- Cùng dữ liệu nguồn cho cùng số dòng và tổng tiền (PROJECT.md mục 14, ca "DAG chạy lại"). Checksum khác nhau vì CSV có cột `snapshot_id` và `snapshot_cutoff`.
- `published/` có `transactions.csv`, `manifest.json` của lần 2 và `transactions.prev.csv`, `manifest.prev.json` của lần 1.
- `transactions.csv` đọc lại có 23 dòng dữ liệu, khớp `row_count` trong manifest.
- Đối soát: 24 sự kiện = 23 accepted + 1 rejected (`SOURCE_ERROR`) + 0 fraud.
- Ba task `resolve_inputs`, `build_snapshot`, `publish` của lần 2 kết thúc trong 10 giây.
- Trigger tay dùng thời điểm trigger làm cutoff (fix `bc6694c`), nên dữ liệu Spark xử lý sau mốc 00:30 vẫn được đưa vào.

## Lịch chạy

Cả hai DAG đang bật, `airflow dags list-import-errors` không có lỗi.

| DAG | Cron | `next-execution` (UTC) | Giờ Việt Nam |
|---|---|---|---|
| `fx_rate_daily` | `5 0 * * *` | `…T17:05:00+00:00` | 00:05 |
| `report_snapshot_daily` | `30 0 * * *` | `…T17:30:00+00:00` | 00:30 |

`report_snapshot_daily` có `max_active_runs=1` và `retries=2` cách 5 phút (cấu hình lúc chạy 14/12). Ngày 15/12 đã giảm `retry_delay` xuống 30 giây (commit `820c3e9`), để lần trigger nhập sai báo failed sau khoảng 1 phút thay vì 10 phút.

## Kiểm tra lại

```bash
docker exec cc-airflow airflow dags list-runs -d report_snapshot_daily
docker exec cc-namenode hdfs dfs -cat /credit_card/reports/published/manifest.json
docker exec cc-namenode hdfs dfs -ls /credit_card/reports/snapshots
```
