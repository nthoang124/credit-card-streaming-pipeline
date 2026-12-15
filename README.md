# Credit Card Streaming Pipeline

Đồ án thực hành CSC17106 (HD10): mô phỏng giao dịch thẻ tín dụng từ máy POS và xử lý theo thời gian thực bằng **Kafka → Spark Structured Streaming → Hadoop HDFS → Power BI**, lên lịch báo cáo bằng **Airflow**.

- Producer phát từng dòng CSV vào Kafka, mỗi dòng cách nhau ngẫu nhiên 1–5 giây.
- Spark kiểm tra dữ liệu, loại giao dịch fraud, đổi USD sang VND theo tỷ giá Vietcombank (mua chuyển khoản) của ngày đọc, ghi kết quả CSV lên HDFS.
- Airflow lấy tỷ giá hằng ngày và tạo snapshot CSV đã kiểm tra trên HDFS.
- Power BI Desktop đọc snapshot qua WebHDFS, thống kê theo merchant, ngày, tháng, năm.

```mermaid
flowchart LR
    CSV[CSV giao dịch] --> P[Producer]
    P --> K[(Kafka)]
    K --> S[Spark Streaming]
    VCB[Vietcombank<br/>API / web] --> FX[Tỷ giá]
    FX --> H[(HDFS)]
    S --> H
    AF[Airflow<br/>lịch hằng ngày] --> FX
    AF -->|snapshot CSV| H
    H -->|WebHDFS| BI[Power BI Desktop]
```

## Công nghệ

| Thành phần | Phiên bản | Chạy ở đâu |
|---|---|---|
| Apache Kafka (KRaft, 1 broker) | 3.8.1 | Docker |
| Apache Spark Standalone (1 master, 1 worker) | 3.5.10, Python 3.10 | Docker |
| Apache Hadoop HDFS (1 NameNode, 1 DataNode) | 3.3.6 | Docker |
| Apache Airflow (standalone, SQLite) | 2.10.5 | Docker |
| Producer, tỷ giá, test (container `tools`) | Python 3.10 | Docker |
| Power BI Desktop | – | Windows |

Lý do chọn phiên bản và kiến trúc: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Khởi động nhanh

Chỉ cần **Docker** (Docker Desktop cấp ít nhất 8 GB RAM). Không cần cài Python, Java, Spark, Hadoop, WSL hay `make`.

```bash
git clone <địa chỉ repo>
cd credit-card-streaming-pipeline
cp .env.example .env                    # PowerShell: Copy-Item .env.example .env

docker compose up -d --build            # hoặc: make up
docker compose run --rm tools python scripts/smoke_test.py   # hoặc: make smoke
```

Smoke test in `Smoke test PASSED` khi Kafka, HDFS, Spark và Airflow đều sẵn sàng (Airflow có thể cần 2–5 phút ở lần đầu).

| Giao diện | Địa chỉ |
|---|---|
| Airflow | http://localhost:8080 (admin / admin) |
| Spark Master | http://localhost:8081 |
| Kafka UI (xem topic, message) | http://localhost:8082 |
| HDFS NameNode | http://localhost:9870 |

Chạy pipeline, Airflow, Power BI, test và dừng hệ thống: **[docs/HOW_TO_RUN.md](docs/HOW_TO_RUN.md)**.

**Power BI:** máy Windows thêm `127.0.0.1 datanode` vào file hosts, rồi Get Data → Hadoop File (HDFS) → Server `http://localhost:9870/webhdfs/v1/credit_card/reports/published` (Anonymous).

## Chạy demo đầu-cuối

Lệnh `make` ở cột phải là lối tắt; máy không có `make` dùng lệnh `docker compose` ở cột trái. Chi tiết từng bước: [docs/HOW_TO_RUN.md](docs/HOW_TO_RUN.md). Kịch bản trình bày: [docs/demo_checklist.md](docs/demo_checklist.md).

| # | Việc | `docker compose` | `make` |
|---|---|---|---|
| 1 | Khởi động, kiểm tra hệ thống | `docker compose up -d --build`, rồi `docker compose run --rm tools python scripts/smoke_test.py` | `make up`, `make smoke` |
| 2 | Lấy tỷ giá hôm nay (bắt buộc trước Spark) | `docker compose run --rm tools python -m exchange_rate.service` | `make fx` |
| 3 | Chạy Spark (terminal 1, chạy liên tục) | `docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/src/streaming/job.py` | `make stream` |
| 4 | Chạy producer (terminal 2) | `docker compose run --rm -e RUN_ID=<run_id> tools python -m producer.main` | `RUN_ID=<run_id> make produce` |
| 5 | Tạo snapshot cho Power BI | UI Airflow → `report_snapshot_daily` → **Trigger DAG w/ config** → ô `run_id` chỉ nhập `<run_id>` (không dán JSON vào ô này). Hoặc: `docker exec cc-airflow airflow dags trigger report_snapshot_daily -c '{"run_id": "<run_id>"}'` | – |
| 6 | Xem kết quả | `docker exec cc-namenode hdfs dfs -cat /credit_card/reports/published/manifest.json` | – |
| 7 | Power BI Desktop | Mở `powerbi/credit_card_report.pbip`, bấm **Refresh**, đối chiếu `snapshot_id` và tổng VND với manifest | – |
| 8 | Dừng | Dừng producer trước, chờ Spark xử lý hết rồi dừng Spark; `docker compose down` | `make down` |

`<run_id>` do người chạy đặt, theo dạng `run_YYYYMMDD_HHMMSS_<tên>`, ví dụ `run_20261216_090000_demo` (giữ dạng này để lần chạy theo lịch 00:30, vốn không truyền `run_id`, chọn đúng run mới nhất). Đặt `CSV_PATH` trong `.env` để chọn file CSV. Mặc định là 24 dòng mẫu `data/samples/transactions_sample.csv`; CSV đề bài đã có sẵn trong repo tại `data/User0_credit_card_transactions.csv` (19.963 dòng). Gửi hết file thật với nghỉ 1–5 giây mất khoảng 16–17 giờ, nên khi demo đặt `PRODUCER_MAX_ROWS` (ví dụ 20), còn muốn nạp cả file thì đặt `PRODUCER_MIN_DELAY_S=0 PRODUCER_MAX_DELAY_S=0`.

Gặp lỗi (Power BI báo lỗi JSON, không phân giải được `datanode`, Docker treo, Airflow chưa lên): [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md).

## Hiện trạng

Cập nhật 14/12/2026.

| Phần | Trạng thái | Bằng chứng |
|---|---|---|
| Hạ tầng Docker, topic Kafka, cây thư mục HDFS, smoke test | ✅ | `make smoke` |
| Producer (retry, log dòng lỗi) và tỷ giá (API, dự phòng scraping) | ✅ | `tests/test_producer*.py`, `tests/test_exchange_rate.py`, [evidence_b6.md](docs/evidence_b6.md) |
| Spark Streaming: phân loại, join tỷ giá, ghi HDFS | ✅ | `tests/test_streaming*.py`, [evidence_a7.md](docs/evidence_a7.md) |
| Snapshot và công bố trên HDFS, 2 DAG Airflow | ✅ | `tests/test_snapshot.py`, [evidence_d5.md](docs/evidence_d5.md) |
| Đối soát theo `run_id` | ✅ | `scripts/reconcile_run.py`, [evidence_a7.md](docs/evidence_a7.md) |
| Báo cáo Power BI đọc HDFS | ✅ | `powerbi/`, [powerbi/README.md](powerbi/README.md) |
| Phân tích (*) 10 câu | 🟨 câu 5, 9 xong; câu 1–4, 6–8 chờ chạy `scripts/analyze_c.py` | [docs/analysis.md](docs/analysis.md) |

Kiểm tra code: `docker compose run --rm tools pytest -q` (hoặc `make test`), `make test-spark`, `make lint`. Tiến độ chi tiết: [docs/tasks/TASKS.md](docs/tasks/TASKS.md).

## Phân công

| Thành viên | Phụ trách | Task |
|---|---|---|
| A | Spark Streaming, schema chung, tích hợp, đối soát | [A_spark.md](docs/tasks/A_spark.md) |
| B | Producer, tỷ giá (API + scraping) | [B_producer_fx.md](docs/tasks/B_producer_fx.md) |
| C | Power BI, số liệu tính tay, phân tích | [C_powerbi.md](docs/tasks/C_powerbi.md) |
| D | HDFS, Airflow, snapshot, hạ tầng | [D_hdfs_airflow.md](docs/tasks/D_hdfs_airflow.md) |

## Cấu trúc repo

```text
├── compose.yaml        # điểm vào docker compose (include docker/docker-compose.yml)
├── Makefile            # lối tắt: make up / smoke / stream / produce / fx / test …
├── docker/             # Kafka, Hadoop, Spark, Airflow, tools: Dockerfile + config
├── src/
│   ├── common/         # config, schema dùng chung
│   ├── producer/       # producer Kafka (B)
│   ├── exchange_rate/  # tỷ giá API + scraping (B)
│   ├── streaming/      # Spark Structured Streaming (A)
│   └── export/         # snapshot cho Power BI (D)
├── dags/               # DAG Airflow
├── data/User0_credit_card_transactions.csv  # CSV đề bài, 19.963 dòng
├── data/samples/       # 24 dòng CSV mẫu
├── scripts/            # smoke_test.py
├── tests/              # pytest (test_streaming*.py chạy trong Spark)
└── docs/               # thiết kế, hướng dẫn, bằng chứng, phân tích
```

## Tài liệu

| File | Nội dung |
|---|---|
| [HOW_TO_RUN.md](docs/HOW_TO_RUN.md) | Hướng dẫn chạy từng bước |
| [TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) | Xử lý lỗi thường gặp |
| [ARCHITECTURE.md](docs/ARCHITECTURE.md) | Kiến trúc, container, mạng, tài nguyên |
| [PROJECT.md](docs/PROJECT.md) | Thiết kế tổng thể |
| [DATA_CONTRACT.md](docs/DATA_CONTRACT.md) | Định dạng dữ liệu từng bước, `reason_code` |
| [DAG_FLOW.md](docs/DAG_FLOW.md) | Luồng DAG Airflow |
| [demo_checklist.md](docs/demo_checklist.md) | Checklist và kịch bản demo vấn đáp |
| [analysis.md](docs/analysis.md) | Phân tích (*) 10 câu |
| `docs/evidence_*.md` | Bằng chứng chạy thật: B6, A7, D5 |
| [ASSIGNMENT.md](docs/ASSIGNMENT.md) | Đề bài |
