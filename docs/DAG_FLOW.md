# Luồng DAG Airflow – Credit Card Streaming Pipeline

Cập nhật 01/12/2026 · Chủ trì: **D** · Code: [`dags/`](../dags/), [`src/export/snapshot.py`](../src/export/snapshot.py)

Dữ liệu từng bước tuân theo [DATA_CONTRACT.md](DATA_CONTRACT.md). Thiết kế gốc: [PROJECT.md](PROJECT.md) mục 10.

## 1. Tổng quan

Airflow **không** chạy luồng streaming. Producer và Spark chạy liên tục trong phiên mô phỏng. Airflow chỉ lo hai việc định kỳ:

| DAG | Lịch | Việc | Người viết logic |
|---|---|---|---|
| `fx_rate_daily` | 00:05 hằng ngày | Lấy tỷ giá USD/VND của ngày, ghi lên HDFS | B (`exchange_rate.service`) |
| `report_snapshot_daily` | 00:30 hằng ngày | Gộp accepted thành 1 file CSV, công bố cho Power BI | D (`export.snapshot`) |

Múi giờ: `Asia/Ho_Chi_Minh` (đặt trong `docker/airflow/config/airflow.env` và `start_date` của DAG).

```mermaid
flowchart LR
    subgraph Streaming[Chạy liên tục - ngoài Airflow]
        P[Producer] --> K[(Kafka)] --> S[Spark Streaming]
    end
    subgraph Airflow
        F[fx_rate_daily<br/>00:05]
        R[report_snapshot_daily<br/>00:30]
    end
    F -->|rate.json| FX[(HDFS<br/>reference/fx_rates)]
    FX --> S
    S --> ACC[(HDFS<br/>processed/accepted)]
    ACC --> R
    R --> PUB[(HDFS<br/>reports/published)]
    PUB -->|Refresh tay| BI[Power BI Desktop]
```

## 2. Một ngày vận hành

```mermaid
sequenceDiagram
    autonumber
    participant AF as Airflow
    participant VCB as Vietcombank
    participant H as HDFS
    participant SP as Spark
    participant BI as Power BI

    Note over AF: 00:05
    AF->>VCB: fx_rate_daily lấy tỷ giá (API, lỗi thì scraping)
    AF->>H: Ghi fx_date=hôm nay/rate.json (đã có thì bỏ qua)
    Note over SP: Suốt ngày
    SP->>H: Đọc tỷ giá theo fx_date
    SP->>H: Ghi accepted / fraud / rejected
    Note over AF: 00:30 hôm sau
    AF->>H: report_snapshot_daily đọc accepted đến cutoff
    AF->>H: Ghi staging → snapshots → published
    BI->>H: Người xem bấm Refresh, đọc transactions.csv
```

Power BI Desktop không tự refresh theo lịch. Airflow bảo đảm mỗi ngày có một snapshot mới đã kiểm tra. Người xem bấm **Refresh** để nạp.

## 3. DAG `fx_rate_daily`

| Thuộc tính | Giá trị |
|---|---|
| File | [`dags/fx_rate_daily.py`](../dags/fx_rate_daily.py) |
| Lịch | `5 0 * * *` (00:05) |
| `catchup` | `False`: không chạy bù các ngày đã qua |
| `max_active_runs` | 1 |
| Retry | 3 lần, cách nhau 5 phút |
| Task | `fetch_fx_rate` → gọi `exchange_rate.service.get_or_fetch()` |

```mermaid
flowchart LR
    T[fetch_fx_rate] --> C{Đã có rate.json<br/>của hôm nay?}
    C -->|Có| D[Trả bản ghi cũ<br/>không ghi đè]
    C -->|Chưa| A[API Vietcombank]
    A -->|Lỗi| S[Scraping]
    A -->|OK| W[Ghi rate.json]
    S -->|OK| W
    S -->|Lỗi| E[Task lỗi → retry<br/>Spark dùng tỷ giá gần nhất]
```

| | Nội dung |
|---|---|
| Đầu vào | API / trang tỷ giá Vietcombank |
| Đầu ra | `/credit_card/reference/fx_rates/fx_date=YYYY-MM-DD/rate.json` |
| `fx_date` | Ngày **lúc task chạy** theo Asia/Ho_Chi_Minh. Không dùng `ds` vì `ds` của lịch daily là ngày hôm trước, mà nguồn chỉ trả tỷ giá hiện tại |
| Chạy lại | An toàn: đã có file thì không ghi đè |
| Khi lỗi hết retry | Spark dùng tỷ giá ngày gần nhất đã có trên HDFS. Chưa có bản ghi nào thì job Spark dừng (xem DATA_CONTRACT mục 6, #7) |

Ngoài lịch 00:05, đầu mỗi phiên mô phỏng chạy `make fx` hoặc trigger tay DAG này để có tỷ giá ngay.

## 4. DAG `report_snapshot_daily`

| Thuộc tính | Giá trị |
|---|---|
| File | [`dags/report_snapshot_daily.py`](../dags/report_snapshot_daily.py) |
| Lịch | `30 0 * * *` (00:30) |
| `catchup` | `False` |
| `max_active_runs` | 1: chỉ một lần công bố chạy tại một thời điểm |
| Tham số | `run_id` (tùy chọn, null = lấy `run_id` mới nhất), `skip_readiness_sensor` (mặc định `false`), `skip_reconcile_gate` (mặc định `false`) |
| Cutoff | Chạy theo lịch: `data_interval_end` (00:30 hôm đó). Trigger tay: `logical_date` = lúc bấm trigger, để lấy cả dữ liệu Spark vừa xử lý (`data_interval_end` của lần trigger tay là mốc 00:30 gần nhất) |

```mermaid
flowchart LR
    W[wait_for_data_ready<br/>PythonSensor] --> R[resolve_inputs] -->|XCom: inputs| B[build_snapshot] -->|XCom: snapshot_id| G[reconcile_gate<br/>3-way Count/Sum/ID] -->|PASS| P[publish]
```

### Luồng 5 task (bổ sung Data Readiness & Circuit Breaker theo Seminar 2)

| Task | Bước | Việc | Đầu ra |
|---|---|---|---|
| `wait_for_data_ready` | Readiness | `PythonSensor` (`mode="reschedule"`, poke 10s, timeout 300s) so sánh Kafka high-watermark với offset batch đã commit trong checkpoint Spark (`/credit_card/checkpoints/transactions_v1/commits` & `offsets`). Chỉ cho đi tiếp khi `total_lag == 0` và đã có part-file `accepted` | `/credit_card/reports/readiness/latest.json` & `date=YYYY-MM-DD.json` |
| `resolve_inputs` | 1 | Chọn `run_id`, xác định cutoff, liệt kê part-file accepted **đã commit** (bỏ `_spark_metadata`, `_temporary`, file bắt đầu `_` hoặc `.`) | XCom `inputs`: `run_id`, `cutoff`, danh sách file |
| `build_snapshot` | 2–5 | Đọc file, loại trùng `event_id`, hợp nhất (compaction) thành **1 file** CSV + `manifest.json` kèm SHA-256 trong `staging/` | `/credit_card/reports/staging/snapshot_id=<id>/` · XCom `snapshot_id` |
| `reconcile_gate` | Gate | Đối soát 3 chiều giữa Kafka, 3 nhánh HDFS (`accepted` + `fraud` + `rejected`) và staging snapshot: **Count**, **Sum USD/VND (`Decimal`)**, và **ID 2 chiều (`left_anti`)**. Lệch → ghi audit `BLOCKED` và ném `ReconciliationGateError` **chặn `publish`** | `/credit_card/audit/reconciliation/snapshot_id=<id>.json` |
| `publish` | 6–9 | Chép sang `snapshots/`. Đổi tên vào `published/`: file cũ → `transactions.prev.csv`, file mới → `transactions.csv` (tương tự manifest). Đọc lại và đối chiếu với manifest; lỗi thì khôi phục `*.prev.*` | `/credit_card/reports/published/transactions.csv`, `manifest.json` |

### Công bố an toàn

```mermaid
flowchart TB
    S[staging/snapshot_id=X/transactions.csv] --> H[snapshots/snapshot_id=X/ - lưu lịch sử]
    H --> R1[published/transactions.csv → transactions.prev.csv]
    R1 --> R2[staging file → published/transactions.csv]
    R2 --> V{Đọc lại khớp manifest?}
    V -->|Khớp| OK[Thành công, xóa prev nếu muốn]
    V -->|Lệch / lỗi| RB[Khôi phục transactions.prev.csv → transactions.csv<br/>Task lỗi]
```

Nguyên tắc: lỗi ở bất kỳ bước nào thì `published/transactions.csv` vẫn là snapshot hoàn chỉnh gần nhất. Power BI không bao giờ đọc phải file dở dang.

### XCom giữa các task

| Key | Kiểu | Từ → Đến | Nội dung |
|---|---|---|---|
| `inputs` | dict | `resolve_inputs` → `build_snapshot` | `{"run_id": "...", "cutoff": "ISO 8601", "files": ["/credit_card/processed/accepted/..."]}` |
| `snapshot_id` | string | `build_snapshot` → `publish` | `YYYYMMDD_HHmmss` |

Chỉ truyền metadata qua XCom (XCom lưu trong DB của Airflow). Dữ liệu luôn đọc và ghi trên HDFS.

## 5. Quan hệ phụ thuộc

| Phụ thuộc | Cách xử lý |
|---|---|
| Spark cần tỷ giá của `fx_date` | `fx_rate_daily` chạy 00:05 + `make fx` đầu phiên. Thiếu thì dùng tỷ giá gần nhất |
| `report_snapshot_daily` cần accepted đã commit | Chỉ đọc file đã commit, không chờ Spark dừng |
| `report_snapshot_daily` có cần chờ `fx_rate_daily`? | **Không**. Snapshot chỉ đọc accepted đã có `fx_rate`. Không cần sensor giữa 2 DAG |
| Power BI cần file mới | Refresh tay sau khi DAG báo thành công |

## 6. Hiện trạng code

Cập nhật 14/12/2026. Bằng chứng chạy thật: [evidence_d5.md](evidence_d5.md).

| Mục | Hiện trạng | Người |
|---|---|---|
| 2 DAG | ✅ Đã bật, lịch 00:05 và 00:30 (Asia/Ho_Chi_Minh) | D |
| `exchange_rate.service.get_or_fetch()` | ✅ API, dự phòng scraping (B3, B4) | B |
| `export.snapshot.*` | ✅ `resolve_inputs`, `build_snapshot`, `publish` (D2–D4) | D |
| Retry của `report_snapshot_daily` | ✅ `retries=2`, `retry_delay=30 giây` | D |
| `snapshot_id` | Sinh trong `build_snapshot` bằng `now()`, nên retry task này sẽ ra id mới. Chấp nhận được vì `publish` dùng id từ XCom. Ghi chú để không nhầm khi đối soát | D |

## 7. Vận hành

```bash
# UI: http://localhost:8080 (admin / admin)

# Bật / tắt DAG
docker exec cc-airflow airflow dags unpause report_snapshot_daily
docker exec cc-airflow airflow dags pause   report_snapshot_daily

# Chạy tay (demo), có thể chỉ định run_id
docker exec cc-airflow airflow dags trigger fx_rate_daily
docker exec cc-airflow airflow dags trigger report_snapshot_daily -c '{"run_id": "run_20261208_090000_a1b2c3"}'

# Chạy thử 1 task không qua scheduler, không ghi trạng thái
docker exec cc-airflow airflow tasks test report_snapshot_daily resolve_inputs 2026-12-08

# Lỗi import DAG
docker exec cc-airflow airflow dags list-import-errors

# Kiểm tra kết quả trên HDFS
docker exec cc-namenode hdfs dfs -ls -R /credit_card/reports
docker exec cc-namenode hdfs dfs -cat /credit_card/reports/published/manifest.json
```

### Trình tự demo (PROJECT.md mục 13)

Lệnh `make` là lối tắt; máy không có `make` dùng lệnh `docker compose` tương ứng ở [ARCHITECTURE.md](ARCHITECTURE.md) mục 4 "Lệnh chạy".

1. `make up` rồi `make smoke`: kiểm tra Kafka, HDFS, Spark, Airflow.
2. Trigger `fx_rate_daily` (hoặc `make fx`).
3. `make stream` (Spark), rồi ở terminal khác `RUN_ID=<run_id> make produce` (hoặc `docker compose run --rm -e RUN_ID=<run_id> tools python -m producer.main`).
4. Theo dõi accepted, rejected, fraud trên HDFS.
5. Trigger `report_snapshot_daily` với `run_id` đó.
6. Power BI Desktop bấm Refresh, đối chiếu `snapshot_id` và tổng VND với `manifest.json`.
7. Chạy thêm một lô, trigger lại để chứng minh 2 snapshot liên tiếp.
8. Dừng producer trước, chờ Spark xử lý hết, rồi mới dừng Spark.
