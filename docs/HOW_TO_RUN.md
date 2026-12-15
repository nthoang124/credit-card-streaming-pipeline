# Hướng dẫn chạy dự án

Cập nhật 01/12/2026. Áp dụng cho Windows, macOS và Linux. Mọi lệnh chạy từ **thư mục gốc repo**.

Mỗi bước có 2 cách gõ, kết quả như nhau:
- **`docker compose ...`**: dùng được ở mọi terminal (PowerShell, cmd, bash, zsh).
- **`make ...`**: lối tắt cho máy có sẵn `make` (macOS, Linux, WSL).

Gặp lỗi: xem [TROUBLESHOOTING.md](TROUBLESHOOTING.md). Kiến trúc và địa chỉ dịch vụ: [ARCHITECTURE.md](ARCHITECTURE.md).

## 1. Yêu cầu máy

| Cần | Ghi chú |
|---|---|
| Docker Desktop (Windows/macOS) hoặc Docker Engine (Linux) | Compose v2.20 trở lên. Cấp **ít nhất 8 GB RAM** cho Docker (Settings → Resources) |
| Git | Để clone repo |
| Power BI Desktop (Windows) | Chỉ máy làm báo cáo cần |
| Các cổng trống | 8020, 8080, 8081, 8082, 4040, 9864, 9866, 9870, 29092 |

**Không cần** cài Python, Java, Spark, Hadoop, WSL hay `make`: tất cả chạy trong container.

## 2. Chuẩn bị (làm 1 lần)

```bash
git clone <địa chỉ repo>
cd credit-card-streaming-pipeline
```

Tạo file `.env` từ mẫu:

| Terminal | Lệnh |
|---|---|
| bash / zsh | `cp .env.example .env` |
| PowerShell | `Copy-Item .env.example .env` |
| cmd | `copy .env.example .env` |

`.env` chứa tham số chạy (`CSV_PATH`, `RUN_ID`, khoảng nghỉ producer…). Địa chỉ Kafka/HDFS bên trong Docker đã được đặt sẵn, không cần sửa.

**Chỉ máy chạy Power BI:** thêm `127.0.0.1 datanode` vào file hosts của Windows (cần quyền Administrator):

```cmd
:: cmd → chuột phải "Run as administrator"
echo 127.0.0.1 datanode>> C:\Windows\System32\drivers\etc\hosts
ipconfig /flushdns
```

## 3. Khởi động hạ tầng

| Việc | `docker compose` | `make` |
|---|---|---|
| Build và chạy toàn bộ | `docker compose up -d --build --remove-orphans` | `make up` |
| Xem trạng thái | `docker compose ps` | `make ps` |
| Kiểm tra hạ tầng | `docker compose run --rm tools python scripts/smoke_test.py` | `make smoke` |

Lần đầu mất vài phút để tải và build image. Airflow khởi động chậm nhất (có thể 2–5 phút). Nếu smoke test chỉ báo FAIL ở mục Airflow, chờ thêm rồi chạy lại.

Kết quả đúng:

```text
[1] Kafka topic        OK   topic credit_card.transactions.v1 tồn tại (3 partition)
[2] Kafka gửi/nhận     OK
[3] WebHDFS            OK
[4] Spark              OK   1 worker ALIVE
[5] Airflow            OK   scheduler healthy
Smoke test PASSED
```

Giao diện web:

| Dịch vụ | Địa chỉ |
|---|---|
| Airflow | http://localhost:8080 (admin / admin) |
| Spark Master | http://localhost:8081 |
| Spark job đang chạy | http://localhost:4040 |
| Kafka UI (topic, message, consumer group; chỉ xem) | http://localhost:8082 |
| HDFS NameNode | http://localhost:9870 |

## 4. Chạy pipeline

> Bước 4.1–4.3 cần code của B (producer, tỷ giá) và A (Spark job). Khi các module này chưa có, lệnh sẽ báo `No module named ...` hoặc không tìm thấy `job.py`.

Chọn một `RUN_ID` cho phiên chạy, ví dụ `run_20261208_090000_a1b2c3`, và ghi vào `.env` (dòng `RUN_ID=`) hoặc truyền khi chạy producer.

### 4.1. Lấy tỷ giá hôm nay

| `docker compose` | `make` |
|---|---|
| `docker compose run --rm tools python -m exchange_rate.service` | `make fx` |

Hoặc trigger DAG `fx_rate_daily` trên Airflow. **Bắt buộc có ít nhất 1 bản ghi tỷ giá trước khi chạy Spark**: thiếu tỷ giá của ngày đọc thì Spark dùng ngày gần nhất, chưa có bản ghi nào thì job dừng.

### 4.2. Chạy Spark Streaming (terminal 1, để chạy liên tục)

| `docker compose` | `make` |
|---|---|
| `docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/src/streaming/job.py` | `make stream` |

### 4.3. Chạy producer (terminal 2)

| Việc | `docker compose` | `make` |
|---|---|---|
| Gửi toàn bộ CSV | `docker compose run --rm tools python -m producer.main` | `make produce` |
| Chạy thử 10 dòng, chỉ định `RUN_ID` | `docker compose run --rm -e PRODUCER_MAX_ROWS=10 -e RUN_ID=run_20261208_090000_a1b2c3 tools python -m producer.main` | `PRODUCER_MAX_ROWS=10 RUN_ID=run_20261208_090000_a1b2c3 make produce` |

Producer gửi từng dòng, cách nhau ngẫu nhiên 1–5 giây.

### 4.4. Theo dõi kết quả trên HDFS

```bash
docker exec cc-namenode hdfs dfs -ls -R /credit_card/processed
docker exec cc-namenode hdfs dfs -ls -R /credit_card/audit

# Xem message trong Kafka: mở Kafka UI http://localhost:8082 → Topics → credit_card.transactions.v1 → Messages
# hoặc dòng lệnh:
docker exec cc-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic credit_card.transactions.v1 --from-beginning
```

### 4.5. Dừng phiên

Dừng producer trước (Ctrl+C), chờ Spark xử lý hết dữ liệu đã gửi, rồi mới dừng Spark (Ctrl+C).

## 5. Tạo báo cáo bằng Airflow

Hai DAG tạm dừng khi mới tạo. Bật trên UI Airflow, hoặc:

```bash
docker exec cc-airflow airflow dags unpause fx_rate_daily
docker exec cc-airflow airflow dags unpause report_snapshot_daily
```

| DAG | Lịch (Asia/Ho_Chi_Minh) | Việc |
|---|---|---|
| `fx_rate_daily` | 00:05 hằng ngày | Lấy tỷ giá USD/VND, ghi HDFS |
| `report_snapshot_daily` | 00:30 hằng ngày | Gộp giao dịch accepted, ghi `/credit_card/reports/published/transactions.csv` |

Chạy tay khi demo, chỉ định `run_id`:

- **Mọi máy (khuyên dùng):** UI Airflow → DAG `report_snapshot_daily` → nút ▶ **Trigger DAG w/ config** → ô `run_id` chỉ nhập `run_20261208_090000_a1b2c3`. Không dán JSON `{"run_id": ...}` vào ô này: DAG sẽ nhận cả chuỗi JSON làm `run_id` và báo `Không có run_id=...`. Ô **Configuration JSON** bên dưới tự cập nhật theo.
- **bash / zsh:**
  ```bash
  docker exec cc-airflow airflow dags trigger report_snapshot_daily -c '{"run_id": "run_20261208_090000_a1b2c3"}'
  ```
  (PowerShell và cmd xử lý dấu nháy trong JSON khác bash, nên trên Windows dùng UI.)

Xem kết quả:

```bash
docker exec cc-namenode hdfs dfs -cat /credit_card/reports/published/manifest.json
```

> `report_snapshot_daily` cần code snapshot của D (`src/export/snapshot.py`, task D2–D4). Chi tiết DAG: [DAG_FLOW.md](DAG_FLOW.md).

## 6. Xem báo cáo trên Power BI Desktop

1. Get Data → **Hadoop File (HDFS)**.
2. Server: **`http://localhost:9870/webhdfs/v1/credit_card/reports/published`** → Authentication: **Anonymous**.
   Phải có `/webhdfs/v1/...`; chỉ nhập `http://localhost:9870` sẽ lỗi *"unexpected character in the JSON input"*.
3. **Transform Data** → ở dòng `transactions.csv` bấm **Binary**.
4. Xóa bước "Changed Type" tự động. Đặt **Text** cho `merchant_name`, `user_id`, `card_id`, `zip`, `mcc`, `event_id`, `run_id`; **Decimal** cho `amount_usd`, `fx_rate`, `amount_vnd`; **Date** cho `transaction_date`, `fx_date`.
5. Sau mỗi lần DAG báo cáo chạy xong: bấm **Refresh**, đối chiếu `snapshot_id` với `manifest.json`.

Chưa có `transactions.csv`? Thử kết nối bằng file mẫu, xem [TROUBLESHOOTING.md](TROUBLESHOOTING.md) mục 1. Chi tiết mô hình báo cáo: [tasks/C_powerbi.md](tasks/C_powerbi.md).

## 7. Test và kiểm tra code

| Việc | `docker compose` | `make` |
|---|---|---|
| Unit test thường (container `tools`) | `docker compose run --rm tools pytest -q` | `make test` |
| Unit test Spark `tests/test_streaming*.py` (trong `spark-master`, cần cụm đang chạy) | `docker compose exec -w /opt/spark-apps spark-master sh -c 'python3 -m pytest -q -p no:cacheprovider tests/test_streaming*.py'` | `make test-spark` |
| Lint | `docker compose run --rm tools ruff check src dags tests scripts` | `make lint` |
| PySpark shell nối cụm | `docker compose exec spark-master /opt/spark/bin/pyspark` | `make spark-shell` |

Sửa `pyproject.toml` / `uv.lock` thì build lại image tools: `docker compose build tools` (lệnh `make` tự build).

## 8. Dừng và dọn dẹp

| Việc | `docker compose` | `make` |
|---|---|---|
| Dừng, **giữ** dữ liệu | `docker compose down` | `make down` |
| Xem log 1 dịch vụ | `docker compose logs -f --tail=100 airflow` | `make logs s=airflow` |
| Tạo lại topic + thư mục HDFS | `docker compose up kafka-init hdfs-init` | `make init` |
| Dừng và **XÓA toàn bộ dữ liệu** (Kafka, HDFS, Airflow) | `docker compose down -v` | `make reset` |

Đổi cột đầu ra của Spark thì xóa checkpoint tương ứng trong `/credit_card/checkpoints/` trước khi chạy lại (DATA_CONTRACT.md).

## 9. Trình tự demo (tóm tắt)

1. `make up` → `make smoke` (5/5 OK).
2. `make fx` hoặc trigger `fx_rate_daily`.
3. Terminal 1: `make stream`. Terminal 2: `RUN_ID=<run_id> make produce`.
4. Theo dõi accepted / rejected / fraud trên HDFS.
5. Trigger `report_snapshot_daily` với `run_id` đó.
6. Power BI: Refresh, đối chiếu `snapshot_id` và tổng VND với `manifest.json`.
7. Chạy thêm một lô, trigger lại, Refresh để thấy snapshot thứ hai.
8. Dừng producer → chờ Spark xử lý hết → dừng Spark.

Chi tiết: [PROJECT.md](PROJECT.md) mục 13, [DAG_FLOW.md](DAG_FLOW.md) mục 7.
