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

## Hiện trạng 

| Phần | Trạng thái |
|---|---|
| Hạ tầng Docker, topic Kafka, cây thư mục HDFS, smoke test | ✅ Chạy được |
| Kết nối Power BI Desktop ↔ HDFS (WebHDFS) | ✅ Đã kiểm tra với file mẫu |
| Khung 2 DAG Airflow (`fx_rate_daily`, `report_snapshot_daily`) | ✅ Nạp được, logic task chưa viết |
| Producer, dịch vụ tỷ giá | ⬜ Đang làm (B) |
| Spark Streaming job | ⬜ Đang làm (A) |
| Snapshot cho Power BI | ⬜ Đang làm (D) |
| Báo cáo Power BI, phân tích | ⬜ Đang làm (C) |

Tiến độ chi tiết: [docs/tasks/TASKS.md](docs/tasks/TASKS.md). Hạn nộp: **16/12/2026**.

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
│   ├── producer/       # B
│   ├── exchange_rate/  # B
│   ├── streaming/      # A
│   └── export/         # snapshot cho Power BI (D)
├── dags/               # DAG Airflow
├── data/User0_credit_card_transactions.csv  # CSV đề bài, 19.963 dòng
├── data/samples/       # 24 dòng CSV mẫu
├── scripts/            # smoke_test.py
├── tests/              # pytest (test_streaming*.py chạy trong Spark)
└── docs/               # tài liệu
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
| [ASSIGNMENT.md](docs/ASSIGNMENT.md) | Đề bài |
