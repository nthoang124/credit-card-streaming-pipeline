# A – Spark Streaming, tích hợp, đối soát

Kế hoạch chung: [TASKS.md](TASKS.md) · Nhánh git: `feat/streaming`

## Phạm vi

- `src/streaming/job.py` (tạo mới), `src/common/` (chủ trì `schemas.py`)
- Cấu hình Spark: `docker/spark/config/spark-defaults.conf`
- Duyệt mọi PR đổi `schemas.py` hoặc `docs/PROJECT.md`

## Đầu vào / đầu ra

| | Nội dung | Từ / Cho |
|---|---|---|
| Nhận | Sự kiện JSON trong topic `credit_card.transactions.v1` | B |
| Nhận | Tỷ giá `/credit_card/reference/fx_rates/fx_date=YYYY-MM-DD/rate.json` | B |
| Giao | CSV `/credit_card/processed/accepted/run_id=.../ingestion_date=.../` | D |
| Giao | `/credit_card/audit/fraud/`, `/credit_card/audit/rejected/` | C (phân tích *) |
| Giao | `data/fixtures/accepted_sample.csv` (02/12) | C, D |

## Task

| ID | Việc | Hạn | Phụ thuộc | Xong khi | Trạng thái |
|---|---|---|---|---|---|
| A0 | Tạo dữ liệu giả `data/fixtures/accepted_sample.csv`: khoảng 50 dòng, đúng `PUBLISHED_COLUMNS` (chốt cùng C, D trong ngày). Có đủ: nhiều merchant/city, nhiều ngày-tháng-năm, merchant_name âm, giao dịch online (city `ONLINE`, state rỗng), 2 `run_id`, vài `event_id` trùng để test loại trùng | 02/12 | Chốt `PUBLISHED_COLUMNS` | C và D dùng được từ 03/12. Kèm 1 dòng ghi tổng số dòng và tổng VND mong đợi | ✅ `data/fixtures/accepted_sample.csv` |
| A1 | Điều phối M0: rà `schemas.py`, chốt quy tắc Amount âm / Errors? / city trống, ghi vào PROJECT.md | 02/12 | B1 | Có commit cập nhật tài liệu, 4 người đồng ý | ✅ PROJECT.md mục 5, DATA_CONTRACT mục 6 |
| A2 | `src/streaming/job.py`: đọc Kafka, parse JSON theo `event_spark_schema()`, in ra console | 03/12 | A1 | `make stream` in được sự kiện do producer gửi | ✅ `src/streaming/job.py` |
| A3 | Phân loại theo thứ tự ưu tiên ở DATA_CONTRACT mục 4: INVALID_SCHEMA / INVALID_DATE / INVALID_AMOUNT / FRAUD / SOURCE_ERROR / ACCEPTED. Spark là nơi **duy nhất** kiểm tra nghiệp vụ | 05/12 | A2 | Mỗi sự kiện có đúng 1 trạng thái. Fraud không vào accepted. Ngày không tồn tại (vd 2002-02-30) vào rejected | ✅ `src/streaming/classification.py` |
| A4 | Join tỷ giá: đọc lại `reference/fx_rates` **trong mỗi micro-batch**, lấy bản ghi `fx_date` gần nhất ≤ `fx_date` sự kiện (chưa có bản ghi nào thì raise), tính `amount_vnd` HALF_UP bằng Decimal | 06/12 | A3, B3 | Ví dụ 10 USD × 25.000 = 250.000 VND đúng | ✅ `src/streaming/exchange_rate.py` |
| A5 | Ghi CSV qua `foreachBatch`: `processed/accepted`, `audit/rejected`, `audit/fraud`, partition `run_id` + `ingestion_date`, checkpoint HDFS | 08/12 | A4 | Có part-file trên HDFS, đủ cột như `ACCEPTED_COLUMNS` | ✅ `src/streaming/storage.py` |
| ~~A6~~ | *Bỏ (01/12): không còn pending_fx, Spark dùng tỷ giá gần nhất* | – | – | – | – |
| A7 | Kiểm tra kết quả đối soát từ script B9: giải thích mọi chênh lệch, đối chiếu với snapshot của D | 12/12 | B9, D3 | Có bảng đối soát trong `docs/`, tổng sự kiện = accepted + fraud + rejected theo `run_id` | ✅ [evidence_a7.md](../evidence_a7.md) |
| ~~A8~~ | *Đã chuyển cho B (B8) theo quyết định M0: hàm chuẩn hóa nằm phía producer* | – | – | – | – |
| X1 | Viết phần Spark trong báo cáo | 12/12 | | | ⬜ |
| X4 | Nộp Moodle | 16/12 | | | ⬜ |

## Chạy và kiểm tra

```bash
make up                 # bật toàn bộ stack       | docker compose up -d --build
make stream             # spark-submit job        | docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/src/streaming/job.py
make spark-shell        # PySpark shell nối cụm   | docker compose exec spark-master /opt/spark/bin/pyspark
make test               # pytest (container tools)| docker compose run --rm tools pytest -q
make test-spark         # test Spark (spark-master) | xem "Lưu ý kỹ thuật" bên dưới
```

- Máy không có `make` (Windows) dùng lệnh `docker compose` bên phải. Bảng đầy đủ: ARCHITECTURE.md mục 4 "Lệnh chạy".
- Spark Master UI: http://localhost:8081 · Job UI: http://localhost:4040
- Cụm có **1 worker** (2 core, 2 GB). Mỗi job được 1 executor 2 core, 1 GB; driver 1 GB chạy trong `spark-master` (`docker/spark/config/spark-defaults.conf`).
- Xem dữ liệu đầu ra: `docker exec cc-namenode hdfs dfs -ls -R /credit_card/processed`

Lỗi khi chạy test (`make test`, `make test-spark`): xem [TROUBLESHOOTING.md](../TROUBLESHOOTING.md) mục 6.

## Lưu ý kỹ thuật

- Job chạy **trong container**, Python 3.10. Không dùng cú pháp chỉ có ở 3.11+ (ví dụ `except*`, `tomllib`).
- Trong cụm dùng `kafka:9092` và `hdfs://namenode:8020` (đã có trong `docker/spark/config/spark.env`), không dùng `localhost`.
- `src/` được mount vào mọi node tại `/opt/spark-apps/src` và đã có trong `PYTHONPATH`, nên `from common.schemas import ...` chạy được, không cần `--py-files`.
- Image Spark chưa có thư viện Python ngoài. Cần thêm thì sửa `docker/spark/Dockerfile`.
- **Unit test Spark:** đặt trong `tests/test_streaming*.py`, chạy bằng `make test-spark` (hoặc `docker compose exec -w /opt/spark-apps spark-master sh -c 'python3 -m pytest -q -p no:cacheprovider tests/test_streaming*.py'`). Lệnh chạy pytest ngay trong `spark-master` (Python 3.10, pyspark 3.5.10, pytest 9.2.0), cần `make up` trước.
  - Dùng fixture `spark` trong `tests/conftest.py`: SparkSession `local[2]`, đọc/ghi file local (`fs.defaultFS=file:///`), không đụng cụm và HDFS.
  - Container `tools` (`make test`) không có pyspark/Java nên tự bỏ qua `test_streaming*.py`. Ngược lại image Spark không có `confluent-kafka`, `hdfs`…, nên đừng import code producer/tỷ giá trong test Spark.
  - Đặt test Spark ở file tên khác (không khớp `test_streaming*`) thì `make test` báo lỗi import pyspark.
- **Quyết định M0:** sự kiện từ Kafka có đúng kiểu JSON nhưng giá trị có thể sai (ngày không tồn tại, tiền không phải số, `is_fraud` null). Không giả định producer đã kiểm tra. Chi tiết: DATA_CONTRACT mục 4.
- Tiền dùng `DecimalType`, không dùng `double`. Làm tròn HALF_UP: `F.round()` của Spark là HALF_UP với Decimal.
- Mỗi query streaming cần checkpoint riêng dưới `/credit_card/checkpoints/`. Đổi schema đầu ra thì xóa checkpoint cũ.
