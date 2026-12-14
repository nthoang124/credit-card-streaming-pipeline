# B – Producer Kafka và tỷ giá

Kế hoạch chung: [TASKS.md](TASKS.md) · Nhánh git: `feat/producer-fx`

## Phạm vi

- `src/producer/main.py` (tạo mới)
- `src/exchange_rate/api.py`, `service.py` (tạo mới), `scraper.py` (đã có stub), `models.py` (đã có)

## Đầu vào / đầu ra

| | Nội dung | Từ / Cho |
|---|---|---|
| Nhận | File CSV đề bài (header theo `SOURCE_COLUMNS`) | Giảng viên |
| Nhận | Tỷ giá USD/VND mua chuyển khoản từ Vietcombank | API / website |
| Giao | Sự kiện JSON theo `EVENT_FIELDS` vào topic `credit_card.transactions.v1` | A |
| Giao | `/credit_card/reference/fx_rates/fx_date=YYYY-MM-DD/rate.json` theo `FX_RATE_COLUMNS` | A, D (DAG `fx_rate_daily`) |
| Giao | Kết quả phân tích câu 5, 9 | C |
| Giao | Bảng số liệu đối soát (B9) | A |

## Task

| ID | Việc | Hạn | Phụ thuộc | Xong khi | Trạng thái |
|---|---|---|---|---|---|
| B1 | Kiểm tra CSV thật: số dòng, Amount âm, Errors?, city trống, ý nghĩa Card. Báo cho A trước M0 | 02/12 | – | Có ghi chú số liệu gửi A | ✅ |
| B2 | `src/producer/main.py`: đọc CSV từng dòng → JSON theo `EVENT_FIELDS`, nghỉ ngẫu nhiên 1–5 giây, key `user_id_card_id`, `event_id` xác định. Chỉ chuẩn hóa định dạng, **không** kiểm tra nghiệp vụ (DATA_CONTRACT mục 4) | 03/12 | A1 | Console consumer thấy message đúng schema. Dòng có ngày/tiền sai vẫn được gửi | ✅ |
| B3 | `src/exchange_rate/api.py` + `service.py`: lấy USD mua chuyển khoản từ XML Vietcombank, ghi `reference/fx_rates/fx_date=.../rate.json`, đã có thì không ghi lại | 03/12 | – | `make fx` tạo file trên HDFS | ✅ |
| B4 | `src/exchange_rate/scraper.py`: dự phòng scraping khi API lỗi | 05/12 | B3 | Đổi `FX_API_URL` sai thì vẫn lấy được tỷ giá qua scraping | ✅ |
| B5 | Producer: retry khi gửi lỗi (giữ nguyên `event_id`), ghi log dòng không đọc được (sai số cột), `RUN_ID` cấu hình được | 07/12 | B2 | Dòng sai số cột có trong log kèm số dòng và lý do | ✅ |
| B6 | Ca kiểm thử: phiên chạy qua nửa đêm đổi `fx_date`; cả hai nguồn tỷ giá lỗi thì Spark dùng tỷ giá ngày gần nhất (`fx_date` trong accepted là ngày cũ) | 10/12 | B4, A5 | Có log làm bằng chứng | ⬜ |
| B8 | Unit test hàm chuẩn hóa định dạng của producer (tiền, giờ, ngày, ZIP, is_fraud), gồm cả ca giá trị sai được gửi nguyên văn. *Chuyển từ A8 theo quyết định M0* | 10/12 | B2 | `make test` qua | ✅ |
| B9 | Script đối soát theo `run_id`: đếm số dòng CSV đã đọc, số dòng lỗi trong log producer, số sự kiện trong Kafka, và số `event_id` duy nhất trong accepted / fraud / rejected trên HDFS. Xuất bảng cho A kiểm tra (A7). *Tách từ A7* | 11/12 | A5, B5 | Chạy 1 lệnh ra bảng số liệu của 1 `run_id` | ✅ |
| B7 | Phân tích (*) câu 5 và 9 (giao dịch liên tiếp, người dùng nhiều lỗi/fraud), giao số liệu cho C | 12/12 | A5 | Có kết quả và ngưỡng ghi rõ | ✅ |
| X1 | Viết phần producer và tỷ giá trong báo cáo | 12/12 | | | ⬜ |

## Chạy và kiểm tra

```bash
docker compose up -d --build                                            # make up
docker compose run --rm tools python scripts/inspect_csv.py             # kiểm tra CSV nguồn (B1)
docker compose run --rm tools python scripts/reconcile_run.py <run_id>  # đối soát theo run_id (B9)
docker compose run --rm tools python -m producer.main                   # make produce
docker compose run --rm -e PRODUCER_MAX_ROWS=10 tools python -m producer.main   # PRODUCER_MAX_ROWS=10 make produce
docker compose run --rm tools python -m exchange_rate.service           # make fx
docker compose run --rm tools pytest -q                                 # make test

# Xem message đã gửi
docker exec cc-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic credit_card.transactions.v1 --from-beginning
```

Cấu hình đọc từ `.env` qua `common.config.settings` (xem `.env.example`). Lệnh `make` chỉ là lối tắt, máy không có `make` (Windows) dùng lệnh `docker compose` bên trái.

## Lưu ý kỹ thuật

- Producer và tỷ giá chạy trong container `tools` (Python 3.10, trong mạng Docker), nên dùng `kafka:9092` và `http://namenode:9870`. Compose đã đặt sẵn các biến này, không cần sửa `.env`, không cần sửa file hosts.
- Thêm thư viện thì sửa `pyproject.toml` rồi `uv lock` (hoặc nhờ người có uv), image `tools` tự build lại ở lần chạy `make` sau, hoặc chạy `docker compose build tools`.
- Code tỷ giá còn chạy trong Airflow (Python 3.11) qua DAG `fx_rate_daily`, gọi `exchange_rate.service.get_or_fetch()`. Giữ đúng tên hàm này.
- `fx_date` là ngày **đọc dòng** theo `APP_TIMEZONE`, không phải ngày giao dịch gốc.
- `event_id` phải xác định từ `run_id + source_file_id + source_row_number`, để gửi lại không tạo bản ghi mới.
- Giữ `merchant_name`, `zip`, `mcc`, `user_id`, `card_id` là chuỗi. ZIP trong CSV có dạng `91750.0`.
- **Quyết định M0:** producer chỉ bỏ dòng sai số cột (header sai thì dừng). Ngày, tiền, fraud, lỗi nguồn để Spark kiểm tra. Giá trị không chuẩn hóa được thì gửi nguyên văn, `is_fraud` không phải Yes/No thì gửi `null`. Chi tiết: DATA_CONTRACT mục 4.
- URL API: `https://portal.vietcombank.com.vn/Usercontrols/TVPortal.TyGia/pXML.aspx` (lấy thuộc tính `Transfer` của `Exrate CurrencyCode="USD"`). Kiểm tra lại cấu trúc trước khi viết parser.
