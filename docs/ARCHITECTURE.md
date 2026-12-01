# Kiến trúc hệ thống – Credit Card Streaming Pipeline

Cập nhật 01/12/2026 · Chủ trì: **A** (tích hợp) · Hạ tầng: **D**

Tài liệu liên quan: [ASSIGNMENT.md](ASSIGNMENT.md) (đề bài) · [PROJECT.md](PROJECT.md) (thiết kế gốc) · [DATA_CONTRACT.md](DATA_CONTRACT.md) (định dạng dữ liệu) · [DAG_FLOW.md](DAG_FLOW.md) (Airflow) · [HOW_TO_RUN.md](HOW_TO_RUN.md) (hướng dẫn chạy) · [TROUBLESHOOTING.md](TROUBLESHOOTING.md) (xử lý lỗi) · [tasks/](tasks/TASKS.md) (phân công)

## 1. Mục tiêu

Mô phỏng giao dịch thẻ tín dụng từ máy POS và xử lý theo thời gian thực:

1. Phát từng dòng CSV vào **Kafka**, mỗi dòng cách nhau ngẫu nhiên 1–5 giây.
2. **Spark Structured Streaming** đọc ngay khi có sự kiện: kiểm tra, loại fraud, đổi USD sang VND theo tỷ giá Vietcombank trong ngày.
3. Lưu kết quả dạng CSV trên **Hadoop HDFS**.
4. **Airflow** lấy tỷ giá và tạo snapshot báo cáo hằng ngày.
5. **Power BI** đọc snapshot từ HDFS, thống kê theo merchant, ngày, tháng, năm và trả lời 10 câu phân tích (*).

## 2. Sơ đồ tổng thể

```mermaid
flowchart LR
    subgraph RT[Thời gian thực]
        CSV[CSV giao dịch] --> P[Producer<br/>Python]
        P -->|JSON| K[(Kafka<br/>credit_card.transactions.v1)]
        K --> S[Spark Structured Streaming<br/>cụm 1 master + 1 worker]
    end

    subgraph FXS[Tỷ giá]
        API[Vietcombank XML API] --> FXSVC[exchange_rate]
        WEB[Vietcombank website] -.->|dự phòng| FXSVC
    end

    subgraph ST[Lưu trữ HDFS /credit_card]
        FX[(reference/fx_rates)]
        ACC[(processed/accepted)]
        AUD[(audit/fraud<br/>audit/rejected)]
        PUB[(reports/published<br/>transactions.csv)]
    end

    subgraph ORC[Điều phối - Airflow]
        D1[fx_rate_daily 00:05]
        D2[report_snapshot_daily 00:30]
    end

    D1 --> FXSVC --> FX
    FX --> S
    S --> ACC & AUD & PEN
    ACC --> D2 --> PUB
    PUB -->|WebHDFS| BI[Power BI Desktop]
    AUD -->|phân tích *| BI
```

## 3. Thành phần và công nghệ

| Thành phần | Công nghệ | Chạy ở đâu | Vai trò | Người phụ trách |
|---|---|---|---|---|
| Producer | Python 3.10, `confluent-kafka` | Docker: container `tools` (chạy khi gọi) | Đọc CSV, gửi sự kiện JSON | B |
| Message broker | Apache Kafka 3.8.1, chế độ KRaft, 1 node | Docker | Nhận và lưu sự kiện, 3 partition | D |
| Giao diện Kafka | Kafka UI (kafbat) v1.5.1, chế độ chỉ xem | Docker | Xem topic, message, consumer group, lag | D |
| Dịch vụ tỷ giá | Python, `requests`, `lxml`, `beautifulsoup4` | Container `tools` (`make fx`) và Airflow | Lấy USD/VND mua chuyển khoản, ghi HDFS | B |
| Xử lý luồng | Apache Spark 3.5.10 (Scala 2.12, Java 17, Python 3.10), Standalone | Docker: 1 master + 1 worker | Kiểm tra, phân loại, quy đổi VND, ghi HDFS | A |
| Lưu trữ | Apache Hadoop HDFS 3.3.6: 1 NameNode + 1 DataNode, replication 1 | Docker | Lưu tỷ giá, kết quả Spark, snapshot | D |
| Điều phối | Apache Airflow 2.10.5 standalone (SQLite) | Docker | Lịch lấy tỷ giá, tạo và công bố snapshot | D |
| Báo cáo | Power BI Desktop | Windows | Mô hình, biểu đồ, phân tích (*) | C |

### Lý do chọn phiên bản

| Quyết định | Lý do |
|---|---|
| Spark **3.5.10** thay vì 4.x | Nhánh 3.5 vẫn được bảo trì. Hadoop client đi kèm (3.3.4) khớp HDFS 3.3.6. Tài liệu và connector Kafka cho Spark 3.x phổ biến. Spark 4 đổi sang Scala 2.13 và nhiều API, rủi ro với thời hạn dự án |
| Python **3.10** cho toàn dự án | Image Spark 3.5.10 dùng Python 3.10. Driver và executor bắt buộc cùng bản minor. Airflow chạy 3.11, vẫn tương thích với code viết cho 3.10 |
| PySpark **3.5.10** | Phải trùng phiên bản Spark của cụm |
| Kafka **KRaft** | Không cần Zookeeper, ít container hơn |
| **kafbat/kafka-ui** v1.5.1 | Bản fork đang được duy trì của Kafka UI (bản gốc `provectuslabs/kafka-ui` đã ngừng cập nhật). Để chỉ xem, tránh xóa topic nhầm khi demo |
| pytest 9.2.0 cài trong image Spark | Chạy unit test cần SparkSession ngay trong `spark-master` (`make test-spark`), cùng Python/pyspark với job thật. Container `tools` không có Java nên không chạy được test này |
| Connector Kafka cài sẵn trong image Spark | `spark-sql-kafka-0-10_2.12:3.5.10`, `kafka-clients:3.4.1`, `commons-pool2:2.11.1`. Không phải tải `--packages` mỗi lần submit |
| Airflow standalone + SQLite | Đủ cho dev và demo, chỉ 1 container |
| Spark **Standalone**, không dùng YARN | Hadoop chỉ dùng làm nơi lưu trữ (HDFS), đề không yêu cầu YARN. Bỏ ResourceManager/NodeManager giúp tiết kiệm RAM. Tài nguyên tính toán cấu hình ở phía Spark (`spark-worker.env`, `spark-defaults.conf`). Môi trường production thường chạy Spark trên YARN hoặc Kubernetes; đổi chỉ cần sửa `spark.master` |
| **1** Spark worker (2 core, 2 GB) | Dữ liệu mô phỏng nhỏ (1 dòng mỗi 1–5 giây). 1 executor 2 core là đủ, RAM Spark khi chạy job khoảng 3,5 GB thay vì khoảng 7 GB với 2 worker |
| Heap HDFS 512 MB mỗi daemon | Mặc định JVM lấy 1/4 RAM máy. Dữ liệu ít file nên 512 MB là đủ; tăng nếu NameNode báo `OutOfMemoryError` |
| Producer, tỷ giá, test chạy trong container `tools` | Mỗi máy (Windows, macOS, Linux) chỉ cần Docker. Không phụ thuộc WSL, Python trên máy hay file hosts |
| Power BI Desktop chạy ngoài Docker | Power BI Desktop chỉ chạy trên Windows, không có image Docker. Đọc HDFS qua WebHDFS (cổng 9870, 9864) |

## 4. Kiến trúc triển khai

Toàn bộ hạ tầng khai báo trong [`docker/docker-compose.yml`](../docker/docker-compose.yml) (project `credit-card`). File [`compose.yaml`](../compose.yaml) ở gốc repo `include` file này, nên mọi lệnh chạy từ gốc repo chỉ cần `docker compose ...`. Cấu hình từng service nằm ở `docker/<service>/config/`.

Mỗi máy chỉ cần **Docker** (Docker Desktop trên Windows/macOS, Docker Engine trên Linux), không cần WSL, Python hay `make`. Mọi thứ, kể cả producer và lệnh lấy tỷ giá, chạy trong container.

```mermaid
flowchart TB
    subgraph WIN[Máy chạy Power BI - Windows]
        PBI[Power BI Desktop]
        HW[hosts: 127.0.0.1 datanode]
    end

    subgraph HOST[Máy chạy Docker - Windows, macOS hoặc Linux]
        subgraph NET[Docker network: ccnet]
            TOOLS[tools · chạy khi gọi<br/>producer · fx · smoke · pytest]
            KAF[cc-kafka<br/>:9092 nội bộ · :29092 ra ngoài]
            KI[cc-kafka-init<br/>chạy 1 lần]
            KUI[cc-kafka-ui<br/>UI :8082]
            NN[cc-namenode<br/>:8020 RPC · :9870 Web/WebHDFS]
            DN[cc-datanode<br/>:9864 HTTP · :9866 data]
            HI[cc-hdfs-init<br/>chạy 1 lần]
            SM[cc-spark-master<br/>:7077 · UI :8081 · job UI :4040]
            SW[cc-spark-worker<br/>2 core · 2g]
            AF[cc-airflow<br/>UI :8080]
        end
    end

    TOOLS -->|kafka:9092| KAF
    TOOLS -->|http://namenode:9870| NN
    KUI -->|kafka:9092| KAF
    SM --- SW
    SM & SW -->|kafka:9092| KAF
    SM & SW -->|hdfs://namenode:8020| NN
    AF -->|http://namenode:9870| NN
    NN -.redirect.-> DN
    PBI -->|localhost:9870/webhdfs/v1/... → datanode:9864| NN
```

### Container

| Container | Image | Cổng ra máy | Volume | Ghi chú |
|---|---|---|---|---|
| `cc-kafka` | `apache/kafka:3.8.1` | 29092 | `kafka-data` | Listener `INTERNAL` (kafka:9092) và `EXTERNAL` (localhost:29092) |
| `cc-kafka-init` | `apache/kafka:3.8.1` | – | – | Tạo topic theo `TOPICS` rồi thoát |
| `cc-kafka-ui` | `kafbat/kafka-ui:v1.5.1` | 8082→8080 | – | Xem topic, message, consumer group. Chế độ chỉ xem (`KAFKA_CLUSTERS_0_READONLY=true`), heap 256 MB. Cấu hình: `docker/kafka-ui/config/kafka-ui.env` |
| `cc-namenode` | `apache/hadoop:3.3.6` | 8020, 9870 | `namenode-data` | Tự format ở lần chạy đầu. Heap JVM tối đa 512 MB (`HDFS_NAMENODE_OPTS`) |
| `cc-datanode` | `apache/hadoop:3.3.6` | 9864, 9866 | `datanode-data` | Hostname cố định `datanode`. Heap JVM tối đa 512 MB (`HDFS_DATANODE_OPTS`) |
| `cc-hdfs-init` | `apache/hadoop:3.3.6` | – | – | Tạo cây `/credit_card/...` rồi thoát |
| `cc-spark-master` | `cc-spark:3.5.10` (build) | 8081→8080, 4040 | – | Driver của job chạy ở đây (client mode) |
| `cc-spark-worker` | `cc-spark:3.5.10` (build) | – | – | 1 worker, 2 core, 2 GB; chạy 1 executor 2 core |
| `cc-airflow` | `cc-airflow:2.10.5` (build) | 8080 | `airflow-logs` | Mount `dags/` và `src/` chỉ đọc |
| `credit-card-tools-run-…` | `cc-tools:py3.10` (build) | – | – | Profile `tools`, không chạy khi `up`. Mount cả repo vào `/app`, tự xóa sau mỗi lệnh (`run --rm`) |

### Thứ tự khởi động

```mermaid
flowchart LR
    K[kafka] -->|healthy| KI[kafka-init]
    NN[namenode] -->|healthy| DN[datanode]
    NN -->|healthy| HI[hdfs-init]
    DN --> HI
    NN -->|healthy| AF[airflow]
    SM[spark-master] -->|healthy| SW[spark-worker]
```

### Code được nạp vào container thế nào

| Thư mục repo | Spark | Airflow | tools |
|---|---|---|---|
| `src/` | `/opt/spark-apps/src` (mọi node, có trong `PYTHONPATH`) | `/opt/airflow/src` (có trong `PYTHONPATH`) | `/app/src` (có trong `PYTHONPATH`) |
| `dags/` | – | `/opt/airflow/dags` | `/app/dags` |
| `tests/`, `pyproject.toml` | `/opt/spark-apps/tests`, `/opt/spark-apps/pyproject.toml` (chỉ đọc, cho `make test-spark`) | – | `/app/...` |
| `data/`, `scripts/`, `.env` | – | – | `/app/...` (mount cả repo) |
| `docker/spark/config/spark-defaults.conf` | `/opt/spark/conf/spark-defaults.conf` | – | – |

Sửa code trong `src/` thì không cần build lại image, chỉ cần submit lại job. Airflow tự quét lại DAG. Image `tools` cài thư viện theo `pyproject.toml`/`uv.lock`; sửa hai file này thì `make` tự build lại (`run --build`), hoặc chạy `docker compose build tools`.

### Lệnh chạy

Chạy từ gốc repo. Cột `docker compose` dùng được trên mọi máy (PowerShell, cmd, bash, zsh). Cột `make` là lối tắt cho máy có sẵn `make` (macOS, Linux, WSL).

| Việc | `docker compose` | `make` |
|---|---|---|
| Khởi động toàn bộ | `docker compose up -d --build` | `make up` |
| Trạng thái / log | `docker compose ps` · `docker compose logs -f namenode` | `make ps` · `make logs s=namenode` |
| Kiểm tra hạ tầng | `docker compose run --rm tools python scripts/smoke_test.py` | `make smoke` |
| Lấy tỷ giá hôm nay | `docker compose run --rm tools python -m exchange_rate.service` | `make fx` |
| Chạy Spark Streaming | `docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/src/streaming/job.py` | `make stream` |
| Chạy producer | `docker compose run --rm tools python -m producer.main` | `make produce` |
| Producer, ghi đè biến | `docker compose run --rm -e PRODUCER_MAX_ROWS=10 tools python -m producer.main` | `PRODUCER_MAX_ROWS=10 make produce` |
| Test / lint | `docker compose run --rm tools pytest -q` · `docker compose run --rm tools ruff check src dags tests scripts` | `make test` · `make lint` |
| Test Spark (`tests/test_streaming*.py`, trong spark-master) | `docker compose exec -w /opt/spark-apps spark-master sh -c 'python3 -m pytest -q -p no:cacheprovider tests/test_streaming*.py'` | `make test-spark` |
| Tạo lại topic + thư mục HDFS | `docker compose up kafka-init hdfs-init` | `make init` |
| Dừng (giữ dữ liệu) | `docker compose down` | `make down` |
| Dừng và xóa dữ liệu | `docker compose down -v` | `make reset` |

Giá trị trong `.env` (ví dụ `RUN_ID`, `CSV_PATH`) được container `tools` đọc. Các địa chỉ Kafka/HDFS trong container luôn là địa chỉ mạng Docker, không phụ thuộc `.env`.

### Yêu cầu máy

- Docker Desktop cấp ít nhất 8 GB RAM cho Docker (Settings → Resources). Cả cụm dùng khoảng 7.5 GB khi đang chạy job Spark (mục 12).
- Các cổng 8020, 8080, 8081, 8082, 4040, 9864, 9866, 9870, 29092 trên máy chưa bị chiếm.
- Repo dùng [`.gitattributes`](../.gitattributes) để giữ xuống dòng LF. Nếu đã clone trên Windows trước khi có file này mà gặp lỗi `\r: command not found`, đẩy thay đổi của mình lên trước rồi clone lại repo.

## 5. Mạng và địa chỉ

Cùng một dịch vụ có địa chỉ khác nhau tùy nơi gọi. Đây là nguồn lỗi kết nối phổ biến nhất.

| Dịch vụ | Từ trong Docker (Spark, Airflow, tools) | Từ máy host (Power BI, trình duyệt, Python chạy ngoài Docker) |
|---|---|---|
| Kafka | `kafka:9092` | `localhost:29092` |
| HDFS RPC | `hdfs://namenode:8020` | `hdfs://localhost:8020` |
| WebHDFS | `http://namenode:9870` | `http://localhost:9870` |
| Airflow UI | – | http://localhost:8080 |
| Spark UI | – | http://localhost:8081, :4040 |
| Kafka UI | – | http://localhost:8082 (Kafka không có giao diện web riêng; mở `localhost:29092` bằng trình duyệt sẽ không ra gì) |

**Vì sao máy chạy Power BI cần dòng** `127.0.0.1 datanode` **trong file hosts:** khi đọc hoặc ghi qua WebHDFS, NameNode trả về địa chỉ chuyển hướng `http://datanode:9864/...`. Máy bên ngoài Docker phải phân giải được tên `datanode` thì mới theo được chuyển hướng này. Cổng 9864 đã được map ra máy. Trên Windows, thêm vào `C:\Windows\System32\drivers\etc\hosts` bằng quyền Administrator (lệnh cụ thể: [tasks/C_powerbi.md](tasks/C_powerbi.md)).

**Power BI kết nối HDFS:** Get Data → Hadoop File (HDFS), Server nhập đường dẫn WebHDFS đầy đủ, ví dụ `http://localhost:9870/webhdfs/v1/credit_card/reports/published`, Authentication Anonymous. Chỉ nhập `http://localhost:9870` thì Power BI nhận trang HTML của NameNode và báo lỗi *"unexpected character in the JSON input"*.

Spark, Airflow và `tools` chạy trong mạng `ccnet` nên tự phân giải được, không cần cấu hình này. Chỉ khi chạy Python trực tiếp trên máy host (không qua `tools`) mới cần thêm dòng này vào file hosts của máy đó.

## 6. Luồng dữ liệu

Định dạng chi tiết từng bước: [DATA_CONTRACT.md](DATA_CONTRACT.md).

```mermaid
sequenceDiagram
    autonumber
    participant CSV
    participant P as Producer
    participant K as Kafka
    participant S as Spark
    participant H as HDFS
    participant AF as Airflow
    participant BI as Power BI

    AF->>H: 00:05 ghi tỷ giá fx_date hôm nay
    loop Mỗi dòng, cách 1–5 giây
        P->>CSV: Đọc 1 dòng
        P->>P: Chuẩn hóa định dạng, gán event_id, read_at, fx_date
        P->>K: Gửi JSON (key = user_card)
    end
    loop Micro-batch
        S->>K: Đọc sự kiện mới
        S->>H: Đọc tỷ giá theo fx_date
        S->>S: Kiểm tra nghiệp vụ, gán 1 trạng thái cuối
        S->>H: Ghi accepted / fraud / rejected
    end
    AF->>H: 00:30 gộp accepted → snapshot → published
    BI->>H: Refresh, đọc transactions.csv
```

### Phân chia trách nhiệm kiểm tra (đã chốt M0)

| Khâu | Làm | Không làm |
|---|---|---|
| Producer | Kiểm tra header, bỏ dòng sai số cột, chuẩn hóa định dạng | Kiểm tra ngày, tiền, fraud, lỗi nguồn |
| Spark | Mọi kiểm tra nghiệp vụ, gán đúng 1 trạng thái cuối cho mỗi sự kiện | Đọc lại CSV gốc |
| Airflow | Gộp, loại trùng `event_id`, kiểm tra số dòng và tổng tiền khi công bố | Sửa dữ liệu |

### Hai trục thời gian

| Trục | Trường | Dùng cho |
|---|---|---|
| Thời gian giao dịch gốc (năm 2002…, không múi giờ) | `transaction_date`, `transaction_time` | Mọi thống kê nghiệp vụ và phân tích (*) |
| Thời gian hệ thống (Asia/Ho_Chi_Minh) | `read_at`, `fx_date`, `processed_at`, `ingestion_date` | Chọn tỷ giá, partition, vận hành |

Ví dụ: giao dịch ngày 01/09/2002 được đọc ngày 08/12/2026 sẽ dùng tỷ giá ngày 08/12/2026, nhưng báo cáo xếp nó vào tháng 09/2002.

## 7. Tổ chức lưu trữ HDFS

```text
/credit_card/
├── reference/fx_rates/fx_date=YYYY-MM-DD/rate.json        ← B (tỷ giá)
├── processed/accepted/run_id=…/ingestion_date=…/part-*.csv ← A
├── audit/rejected/run_id=…/part-*.csv                       ← A
├── audit/fraud/run_id=…/part-*.csv                          ← A
├── checkpoints/                                             ← Spark
└── reports/
    ├── staging/snapshot_id=…/                               ← D (đang tạo)
    ├── snapshots/snapshot_id=…/                             ← D (lịch sử)
    └── published/transactions.csv, manifest.json            ← D → Power BI
```

Cây thư mục được tạo sẵn bởi `cc-hdfs-init`. Power BI chỉ đọc `reports/published/`.

## 8. Điều phối

Chi tiết: [DAG_FLOW.md](DAG_FLOW.md).

- Producer và Spark chạy liên tục trong phiên mô phỏng, **không** do Airflow khởi động.
- `fx_rate_daily` (00:05): lấy tỷ giá của ngày, đã có thì không ghi đè.
- `report_snapshot_daily` (00:30): `resolve_inputs` → `build_snapshot` → `publish`.
- Power BI Desktop không tự refresh theo lịch. Người xem bấm Refresh sau khi DAG báo thành công.

## 9. Bảo đảm tính đúng

| Vấn đề | Cách xử lý |
|---|---|
| Gửi lại sự kiện (producer retry) | `event_id` xác định từ `run_id + source_file_id + source_row_number`. Snapshot loại trùng theo `event_id` |
| Spark khởi động lại | Checkpoint trên HDFS (`/credit_card/checkpoints/`), đọc tiếp từ offset đã commit |
| Spark ghi dở | Snapshot chỉ đọc file đã commit, bỏ `_temporary`, `_spark_metadata` |
| Thiếu tỷ giá | Spark dùng bản ghi tỷ giá có `fx_date` gần nhất ≤ `fx_date` của giao dịch. HDFS chưa có bản ghi nào thì batch lỗi, job dừng; checkpoint chưa tiến nên không mất dữ liệu: chạy `make fx` rồi `make stream` lại |
| Công bố hỏng giữa chừng | Đổi tên qua `transactions.prev.csv`, đọc lại đối chiếu manifest, lỗi thì khôi phục bản cũ |
| Hai lần công bố chồng nhau | `max_active_runs = 1` |
| Tiền bị sai số | Decimal xuyên suốt, `amount_vnd = round_half_up(amount_usd × fx_rate, 0)` |
| Mã merchant bị đổi | Mọi ID là chuỗi, Power BI đặt kiểu Text |
| Đếm trùng nhiều lần phát lại CSV | Mỗi phiên có `run_id` riêng. Báo cáo lọc theo `run_id` |

## 10. Cấu trúc repo

```text
credit-card-streaming-pipeline/
├── compose.yaml               # include docker/docker-compose.yml, chạy "docker compose" từ gốc repo
├── docker/                    # Hạ tầng (D)
│   ├── docker-compose.yml
│   ├── kafka/    config/ + create-topics.sh
│   ├── hadoop/   config/ + namenode-entrypoint.sh, init-hdfs.sh
│   ├── spark/    config/ + Dockerfile
│   ├── airflow/  config/ + Dockerfile, requirements.txt
│   └── tools/    Dockerfile (Python 3.10 cho producer, fx, smoke, pytest)
├── src/
│   ├── common/                # config.py, schemas.py – hợp đồng dùng chung (A)
│   ├── producer/              # B
│   ├── exchange_rate/         # B
│   ├── streaming/             # A
│   └── export/                # snapshot cho Power BI (D)
├── dags/                      # DAG Airflow (D)
├── powerbi/                   # .pbix (C)
├── data/samples/, data/fixtures/
├── tests/                     # conftest.py (fixture spark); test_streaming*.py → make test-spark
├── scripts/smoke_test.py      # chạy trong container tools
├── docs/
├── Makefile                   # lối tắt cho docker compose: make up / stream / produce / fx / test …
└── pyproject.toml             # Python 3.10, pyspark 3.5.10 (uv)
```

## 11. Giới hạn và ngoài phạm vi

| Giới hạn | Ảnh hưởng | Chấp nhận vì |
|---|---|---|
| 1 broker Kafka, HDFS replication = 1 | Không chịu lỗi node | Môi trường demo một máy |
| Không bảo mật (Kafka PLAINTEXT, HDFS tắt permission, Airflow admin/admin) | Chỉ dùng nội bộ | Ngoài phạm vi đồ án |
| Airflow SQLite | Không chạy song song nhiều task. File DB nằm trong container, tạo lại container (`--force-recreate`, đổi image) thì mất lịch sử chạy DAG và DAG về trạng thái tạm dừng | Chỉ có 2 DAG nhỏ. Dữ liệu thật nằm trên HDFS, không mất |
| 1 Spark worker | Không minh họa được việc chia tải nhiều node | Đủ cho lưu lượng mô phỏng, tiết kiệm RAM |
| Power BI Desktop refresh tay | Báo cáo không tự cập nhật | Bỏ phương án OneDrive và Power BI Service (PROJECT.md mục 10) |
| Tỷ giá chỉ lấy được giá hiện tại | Không quy đổi theo tỷ giá năm 2002 | Đã chốt: tỷ giá theo ngày đọc |

## 12. Tài nguyên máy

| Thành phần | RAM ước tính |
|---|---|
| Kafka | ~1 GB |
| Kafka UI (heap 256 MB) | ~0.3 GB |
| HDFS (NameNode + DataNode, heap tối đa 512 MB mỗi daemon) | ~1 GB |
| Spark master + 1 worker (khi chạy job: driver 1 GB + 1 executor 1 GB, cộng overhead) | ~3.5 GB |
| Airflow | ~1.5–2 GB |
| `tools` (chỉ khi chạy lệnh) | ~0.2 GB |
| **Tổng** | **~7.5 GB** khi đang chạy job Spark. Máy nên có từ 12–16 GB RAM |

Khi không có job Spark, cụm dùng khoảng 3,5 GB (đo ngày 01/12/2026: Spark khoảng 0,4 GB, HDFS khoảng 0,7 GB, Kafka khoảng 0,3 GB, Airflow khoảng 1,7 GB).

Tài nguyên được chỉnh ở: `docker/spark/config/spark-worker.env` (core/RAM worker cấp ra), `docker/spark/config/spark-defaults.conf` (driver, executor), `docker/hadoop/config/hadoop.env` (heap HDFS). Thiếu RAM thì giảm `spark.driver.memory` và `spark.executor.memory` xuống 512m trước.
