# Data Contract – Credit Card Streaming Pipeline

Phiên bản hợp đồng: **schema_version = 1** · Cập nhật 01/12/2026 · Chủ trì: **A**

Tài liệu này là nguồn chuẩn cho mọi dữ liệu đi giữa các khối. Code tương ứng nằm trong [`src/common/schemas.py`](../src/common/schemas.py). Tài liệu và code phải luôn khớp nhau. Nguồn gốc thiết kế: [PROJECT.md](PROJECT.md) mục 4–10.

Ký hiệu trạng thái từng mục:

- ✅ **Đã chốt**: đã có trong `schemas.py`, đúng PROJECT.md.
- 🟨 **Đề xuất**: cần cả nhóm chốt ở mốc M0 (02/12), sau đó cập nhật `schemas.py`.

## 1. Quy ước chung

| Mục | Quy ước |
|---|---|
| Tên trường | `snake_case` |
| Mã hóa | UTF-8 |
| CSV | Dấu phẩy, 1 dòng header, quote chuẩn RFC 4180 khi có dấu phẩy hoặc xuống dòng |
| JSON | UTF-8, có `schema_version` |
| ID, mã thẻ, merchant, ZIP, MCC | Luôn là **chuỗi**, không ép số (giữ số 0 đầu, giữ số âm 64-bit) |
| Tiền, tỷ giá | Decimal chính xác khi xử lý. Trong JSON truyền dưới dạng chuỗi thập phân. Trong CSV không có ký hiệu tiền, không có phân cách hàng nghìn |
| Ngày kỹ thuật | `YYYY-MM-DD` |
| Timestamp | ISO 8601 có offset, ví dụ `2026-12-01T12:24:20+07:00` |
| Múi giờ vận hành | `Asia/Ho_Chi_Minh` (+07:00), áp dụng cho `read_at`, `fx_date`, `processed_at`, lịch Airflow |
| Ngày giờ giao dịch gốc | **Không có múi giờ**, giữ nguyên ý nghĩa nguồn, không quy đổi |
| Giá trị trống | `null` trong JSON, ô rỗng trong CSV |

## 2. Bản đồ dữ liệu

```mermaid
flowchart LR
    SRC[CSV nguồn] -->|B: producer| K[(Kafka<br/>credit_card.transactions.v1)]
    VCB[Vietcombank API / web] -->|B: exchange_rate| FX[(HDFS<br/>reference/fx_rates)]
    K -->|A: Spark| ACC[(processed/accepted)]
    FX -->|A: join fx_date| ACC
    K -->|A| REJ[(audit/rejected)]
    K -->|A| FR[(audit/fraud)]
    ACC -->|D: Airflow| PUB[(reports/published<br/>transactions.csv + manifest.json)]
    PUB -->|C: WebHDFS| BI[Power BI]
    FR -->|C, B: phân tích *| BI
    REJ -->|C, B: phân tích *| BI
```

| Tập dữ liệu | Mục | Người ghi | Người đọc | Trạng thái |
|---|---|---|---|---|
| CSV nguồn | [3.1](#31-csv-nguồn) | Giảng viên | B | ✅ |
| Sự kiện Kafka | [3.2](#32-sự-kiện-kafka) | B | A | ✅ |
| Tỷ giá | [3.3](#33-tỷ-giá) | B | A, D | ✅ |
| accepted | [3.4](#34-giao-dịch-thành-công-accepted) | A | D | ✅ |
| rejected | [3.5](#35-giao-dịch-lỗi-rejected) | A | A, B, C | ✅ |
| fraud | [3.6](#36-giao-dịch-gian-lận-fraud) | A | B, C | ✅ |
| transactions.csv công bố | [3.7](#37-file-công-bố-cho-power-bi) | D | C | ✅ |
| manifest.json | [3.8](#38-manifestjson) | D | C, D | 🟨 |

## 3. Chi tiết từng tập dữ liệu

### 3.1 CSV nguồn

✅ Header cố định theo đề bài (`SOURCE_COLUMNS`). Producer dừng nếu header không khớp. Bảng dưới là quy tắc **chuẩn hóa định dạng** ở producer. Producer không kiểm tra hợp lệ, xem [mục 4](#4-ranh-giới-kiểm-tra-và-reason_code).

```text
User,Card,Year,Month,Day,Time,Amount,Use Chip,Merchant Name,Merchant City,Merchant State,Zip,MCC,Errors?,Is Fraud?
```

| Cột nguồn | Ánh xạ sang | Quy tắc |
|---|---|---|
| User, Card | `user_id`, `card_id` | Chuỗi, bỏ khoảng trắng 2 đầu |
| Year, Month, Day | `transaction_date` | Ghép thành ngày lịch hợp lệ |
| Time | `transaction_time` | `HH:mm` hoặc `HH:mm:ss`, bổ sung `:00` nếu thiếu giây |
| Amount | `amount_usd` | Bỏ `$` và dấu phẩy, giữ dấu âm, 2 chữ số thập phân |
| Use Chip | `use_chip` | Giữ nguyên |
| Merchant Name | `merchant_name` | Giữ nguyên chuỗi, có thể âm |
| Merchant City, Merchant State | `merchant_city`, `merchant_state` | Rỗng thành `null`. Giao dịch online có city = `ONLINE`, state rỗng |
| Zip | `zip` | Chuỗi, bỏ đuôi `.0` (`91750.0` → `91750`); toàn chữ số mà ngắn hơn 5 ký tự thì đệm số 0 đầu (`8053.0` → `08053`) |
| MCC | `mcc` | Chuỗi |
| Errors? | `errors` | Rỗng thành `null` |
| Is Fraud? | `is_fraud` | `Yes` → `true`, `No` → `false`, giá trị khác → `null` (Spark gán lỗi) |

### 3.2 Sự kiện Kafka

✅ Ghi bởi B (`src/producer/`), đọc bởi A (`src/streaming/`).

| Thuộc tính | Giá trị |
|---|---|
| Topic | `credit_card.transactions.v1` (3 partition) |
| Key | `<user_id>_<card_id>`, để giao dịch của cùng một thẻ vào cùng partition, giữ thứ tự |
| Value | JSON UTF-8 theo bảng dưới (`EVENT_FIELDS`) |
| Nhịp gửi | Ngẫu nhiên 1–5 giây mỗi dòng |
| Bootstrap | Trong Docker (Spark, producer trong container `tools`): `kafka:9092` · Từ máy host: `localhost:29092` |

Trường có đúng kiểu JSON nhưng **có thể chưa hợp lệ về nghiệp vụ** (ví dụ `transaction_date = "2002-02-30"`). Spark kiểm tra, xem [mục 4](#4-ranh-giới-kiểm-tra-và-reason_code).

| Trường | Kiểu | Null | Quy tắc |
|---|---|---|---|
| `schema_version` | integer | Không | Luôn = 1 |
| `event_id` | string | Không | Xác định từ `run_id` + `source_file_id` + `source_row_number`. Gửi lại cùng dòng phải ra cùng giá trị |
| `run_id` | string | Không | Mỗi phiên phát lại CSV có `run_id` mới |
| `source_file_id` | string | Không | Dấu vân tay nội dung file nguồn |
| `source_row_number` | integer | Không | Bắt đầu từ 1, không tính header |
| `read_at` | timestamp | Không | Thời điểm producer đọc dòng, offset +07:00 |
| `fx_date` | date | Không | Phần ngày của `read_at` tại Asia/Ho_Chi_Minh. **Không phải** ngày giao dịch |
| `transaction_date` | date | Không | Ngày giao dịch gốc |
| `transaction_time` | string | Không | `HH:mm:ss` |
| `user_id`, `card_id` | string | Không | |
| `amount_usd` | string (decimal) | Không | Ví dụ `"134.09"`, `"-5.00"` |
| `use_chip` | string | Có | |
| `merchant_name` | string | Không | |
| `merchant_city` | string | Có | |
| `merchant_state`, `zip`, `mcc` | string | Có | |
| `errors` | string | Có | |
| `is_fraud` | boolean | Có | `null` khi nguồn không phải Yes/No. Spark gán `INVALID_SCHEMA` |

Ví dụ (dòng 1 của file mẫu):

```json
{
  "schema_version": 1,
  "event_id": "962c86b03e0fdbe7e082c9f8",
  "run_id": "run_20261201_052420_54627d",
  "source_file_id": "b8919c67ab24ebae",
  "source_row_number": 1,
  "read_at": "2026-12-01T12:24:20+07:00",
  "fx_date": "2026-12-01",
  "transaction_date": "2002-09-01",
  "transaction_time": "06:21:00",
  "user_id": "0",
  "card_id": "0",
  "amount_usd": "134.09",
  "use_chip": "Swipe Transaction",
  "merchant_name": "3527213246127876953",
  "merchant_city": "La Verne",
  "merchant_state": "CA",
  "zip": "91750",
  "mcc": "5300",
  "errors": null,
  "is_fraud": false
}
```

### 3.3 Tỷ giá

✅ Ghi bởi B (`src/exchange_rate/`, gọi từ `make fx` hoặc DAG `fx_rate_daily`), đọc bởi A.

| Thuộc tính | Giá trị |
|---|---|
| Đường dẫn | `/credit_card/reference/fx_rates/fx_date=YYYY-MM-DD/rate.json` |
| Định dạng | 1 file JSON, 1 bản ghi |
| Tính bất biến | Đã có file của ngày thì **không ghi đè**. Bản ghi hợp lệ đầu tiên là tỷ giá của cả ngày |

| Trường | Kiểu | Quy tắc |
|---|---|---|
| `fx_date` | date | Ngày áp dụng |
| `base_currency` / `quote_currency` | string | `USD` / `VND` |
| `rate_type` | string | `buy_transfer` (mua chuyển khoản) |
| `rate` | string (decimal 20,6) | VND cho 1 USD, phải > 0 |
| `source` | string | `vietcombank` |
| `retrieval_method` | string | `api` hoặc `scraping` |
| `fetched_at` | timestamp | Lúc lấy |
| `source_published_at` | string hoặc null | Thời điểm nguồn công bố, nếu có |
| `source_reference` | string | URL nguồn |

### 3.4 Giao dịch thành công (accepted)

✅ Ghi bởi A, đọc bởi D. Cột theo đúng thứ tự `ACCEPTED_COLUMNS`.

| Thuộc tính | Giá trị |
|---|---|
| Đường dẫn | `/credit_card/processed/accepted/run_id=<run_id>/ingestion_date=YYYY-MM-DD/part-*.csv` |
| Định dạng | CSV có header, nhiều part-file. Bỏ qua `_spark_metadata`, `_temporary`, file bắt đầu bằng `_` hoặc `.` |
| `ingestion_date` | Ngày hệ thống xử lý (theo `processed_at`), chỉ có trong đường dẫn |

| Trường | Kiểu | Quy tắc |
|---|---|---|
| `event_id`, `run_id`, `source_file_id` | string | Từ sự kiện |
| `source_row_number` | integer | |
| `user_id`, `card_id` | string | |
| `transaction_date` | date | `YYYY-MM-DD` |
| `transaction_date_display` | string | `dd/mm/yyyy` |
| `transaction_time` | string | `HH:mm:ss` |
| `read_at`, `processed_at` | timestamp | |
| `fx_date` | date | `fx_date` của **bản ghi tỷ giá đã dùng** (gần nhất ≤ ngày đọc của sự kiện), để truy ngược tới `reference/fx_rates` |
| `merchant_name` | string | |
| `merchant_city` | string | Có thể rỗng (chốt M0: vẫn accepted). Giao dịch online có giá trị `ONLINE` |
| `merchant_state`, `zip`, `mcc`, `use_chip` | string | Có thể rỗng |
| `amount_usd` | decimal(20,2) | Có thể **âm** (hoàn tiền, chốt M0). Tổng theo merchant là doanh thu ròng |
| `fx_rate` | decimal(20,6) | Lấy từ bản ghi tỷ giá ở trên |
| `amount_vnd` | decimal(24,0) | `round_half_up(amount_usd × fx_rate, 0)` |
| `fx_source`, `fx_rate_type` | string | `vietcombank`, `buy_transfer` |

Ví dụ kiểm thử với tỷ giá giả định 25.000: `amount_usd = 134.09` → `amount_vnd = 3352250`.

#### Cách công bố CSV của Spark (A5)

Cả ba tập accepted, fraud và rejected dùng đường dẫn `run_id=.../ingestion_date=YYYY-MM-DD/batch_id=<id>/part-*.csv`. CSV giữ nguyên các cột và thứ tự theo schema, kể cả `run_id`. D cần liệt kê part-file đệ quy và tách `ingestion_date` từ đường dẫn.

Spark ghi vào thư mục `batch_id=<id>.staging`, rồi đổi tên thành thư mục đích sau khi ghi xong. Bước liệt kê phải bỏ toàn bộ cây thư mục có hậu tố `.staging`, cùng các file/thư mục bắt đầu bằng `_` hoặc `.`. Các tập audit cũng có partition ngày xử lý.

Checkpoint của query là `/credit_card/checkpoints/transactions_v1`. Batch lưu thời điểm xử lý của lần thử đầu trong `batch_times` ở checkpoint để retry qua ngày vẫn giữ partition. Chạy lại batch bỏ qua thư mục đích đã công bố. Giữ nguyên checkpoint khi khởi động lại, vì batch ID và thời điểm xử lý thuộc cùng một lịch sử query. Chỉ chạy một query ghi đầu ra này tại một thời điểm. Đầu ra của các nhánh có thể được công bố ở các thời điểm khác nhau trong lúc retry.

### 3.5 Giao dịch lỗi (rejected)

✅ Ghi bởi A. Cột theo đúng thứ tự `REJECTED_COLUMNS`. Có thêm các cột nghiệp vụ (chốt M0) để phân tích (*) tính tỷ lệ lỗi theo user, city, merchant mà không phải tách `raw_value`.

| Thuộc tính | Giá trị |
|---|---|
| Đường dẫn | `/credit_card/audit/rejected/run_id=<run_id>/part-*.csv` |

| Trường | Kiểu | Null | Ghi chú |
|---|---|---|---|
| `event_id`, `run_id` | string | Có nếu JSON hỏng | |
| `reason_code` | string | Không | Xem [mục 4](#4-ranh-giới-kiểm-tra-và-reason_code) |
| `reason_detail` | string | Có | Mô tả ngắn, ví dụ trường nào sai |
| `raw_value` | string | Không | Nguyên văn JSON nhận từ Kafka |
| `user_id`, `card_id`, `merchant_name`, `merchant_city`, `transaction_date`, `transaction_time`, `amount_usd`, `errors` | string | Có | Lấy được trường nào thì ghi trường đó, giữ nguyên văn (chưa ép kiểu) |
| `processed_at` | timestamp | Không | |

### 3.6 Giao dịch gian lận (fraud)

✅ Ghi bởi A. Cột theo đúng thứ tự `FRAUD_COLUMNS`. Fraud **không bao giờ** vào accepted.

| Thuộc tính | Giá trị |
|---|---|
| Đường dẫn | `/credit_card/audit/fraud/run_id=<run_id>/part-*.csv` |

| Trường | Kiểu | Ghi chú |
|---|---|---|
| `event_id`, `run_id` | string | |
| `user_id`, `card_id` | string | |
| `transaction_date`, `transaction_time` | date, string | |
| `merchant_name`, `merchant_city`, `merchant_state`, `mcc` | string | |
| `amount_usd` | decimal(20,2) | Phục vụ câu 6 và 7 |
| `errors` | string | Có thể null |
| `is_fraud` | boolean | Luôn `true` |
| `processed_at` | timestamp | |

### 3.7 File công bố cho Power BI

✅ Ghi bởi D (DAG `report_snapshot_daily`), đọc bởi C. Cột theo đúng thứ tự `PUBLISHED_COLUMNS` (chốt M0).

| Thuộc tính | Giá trị |
|---|---|
| Đường dẫn | `/credit_card/reports/published/transactions.csv` (cố định) |
| Định dạng | **Đúng 1 file** CSV, UTF-8, có header |
| Nội dung | Snapshot tích lũy của 1 `run_id`: toàn bộ accepted đến `snapshot_cutoff`, mỗi `event_id` đúng 1 dòng |
| Lịch sử | Bản sao ở `/credit_card/reports/snapshots/snapshot_id=<id>/` |

`PUBLISHED_COLUMNS` = `ACCEPTED_COLUMNS` + 3 cột (theo thứ tự):

| Trường thêm | Kiểu | Nguồn |
|---|---|---|
| `ingestion_date` | date | Tách từ đường dẫn partition |
| `snapshot_id` | string | `YYYYMMDD_HHmmss` lúc tạo snapshot |
| `snapshot_cutoff` | timestamp | Cutoff của lần chạy DAG: `data_interval_end` nếu chạy theo lịch, lúc trigger nếu trigger tay (DAG_FLOW mục 4) |

Kiểu dữ liệu Power BI phải đặt thủ công:

| Kiểu Power BI | Cột |
|---|---|
| Text | `event_id`, `run_id`, `source_file_id`, `user_id`, `card_id`, `merchant_name`, `merchant_city`, `merchant_state`, `zip`, `mcc`, `use_chip`, `transaction_date_display`, `transaction_time`, `fx_source`, `fx_rate_type`, `snapshot_id` |
| Decimal | `amount_usd`, `fx_rate`, `amount_vnd` |
| Whole number | `source_row_number` |
| Date | `transaction_date`, `fx_date`, `ingestion_date` |
| Date/Time | `read_at`, `processed_at`, `snapshot_cutoff` |

Power BI: `merchant_city` rỗng hiển thị là "(Không rõ)". `amount_usd` âm là hoàn tiền, tách được bằng điều kiện `amount_usd < 0`.

### 3.8 manifest.json

🟨 Ghi bởi D cạnh file công bố: `/credit_card/reports/published/manifest.json`.

```json
{
  "snapshot_id": "20261208_003012",
  "run_id": "run_20261208_090000_a1b2c3",
  "snapshot_cutoff": "2026-12-08T00:30:00+07:00",
  "schema_version": 1,
  "row_count": 1234,
  "total_amount_vnd": "40567890000",
  "checksum_sha256": "…",
  "published_at": "2026-12-08T00:31:05+07:00"
}
```

`row_count` và `total_amount_vnd` phải khớp khi đọc lại file công bố. Power BI không nạp manifest vào mô hình, chỉ dùng để đối chiếu.

## 4. Ranh giới kiểm tra và reason_code

✅ **Đã chốt M0 (01/12/2026).** Mỗi lỗi chỉ được kiểm tra **ở một nơi**:

- Producer **chỉ loại dòng không đọc được** (sai số cột, sai header).
- **Mọi kiểm tra nghiệp vụ** (ngày, tiền, fraud, lỗi nguồn) do Spark làm.

| Nơi | Kiểm tra | Hành động khi lỗi |
|---|---|---|
| Producer (B) | Header sai | Dừng toàn bộ, không gửi gì |
| Producer (B) | Dòng sai số cột | Bỏ dòng, ghi log producer kèm số dòng và lý do. Không gửi Kafka |
| Spark (A) | Mọi kiểm tra nghiệp vụ | Ghi rejected / fraud / accepted theo bảng dưới |

### Chuẩn hóa ở producer: chỉ đổi định dạng, không kiểm tra hợp lệ

Producer vẫn đổi dòng CSV sang định dạng sự kiện (mục 3.1), nhưng **không bao giờ bỏ dòng** vì giá trị sai. Giá trị không chuẩn hóa được thì gửi nguyên văn để Spark kiểm tra và ghi lý do.

| Trường sự kiện | Chuẩn hóa được | Không chuẩn hóa được |
|---|---|---|
| `transaction_date` | Ghép `Year-Month-Day` thành `YYYY-MM-DD` (đệm số 0, **không** kiểm tra ngày có tồn tại) | Gửi nguyên văn `"<Year>-<Month>-<Day>"` |
| `transaction_time` | `HH:mm` → `HH:mm:ss` | Gửi nguyên văn |
| `amount_usd` | Bỏ `$` và dấu phẩy, giữ dấu âm | Gửi nguyên văn |
| `zip` | Bỏ đuôi `.0`, đệm số 0 đầu cho đủ 5 số nếu toàn chữ số | Gửi nguyên văn |
| Trường chuỗi rỗng | → `null` | – |
| `is_fraud` | `Yes` → `true`, `No` → `false` | `null` (Spark gán `INVALID_SCHEMA`) |

Hệ quả: các trường trong sự kiện Kafka (mục 3.2) có đúng **kiểu JSON** nhưng **có thể chưa hợp lệ về nghiệp vụ**. Spark không được giả định giá trị đã đúng.

### Trạng thái cuối do Spark gán

Spark gán **đúng 1 trạng thái cuối** cho mỗi sự kiện, xét theo thứ tự ưu tiên:

| Ưu tiên | Trạng thái | Điều kiện | Ghi vào |
|---|---|---|---|
| 1 | `INVALID_SCHEMA` | JSON hỏng, thiếu trường bắt buộc, `is_fraud` null hoặc sai kiểu | rejected |
| 2 | `INVALID_DATE` | `transaction_date` hoặc `transaction_time` không hợp lệ | rejected |
| 3 | `INVALID_AMOUNT` | `amount_usd` không phải số. Số **âm** là hoàn tiền, hợp lệ | rejected |
| 4 | `FRAUD` | `is_fraud = true` | fraud |
| 5 | `SOURCE_ERROR` | `errors` khác null (giao dịch bị từ chối: Insufficient Balance, Bad PIN, ...). Không cộng doanh thu | rejected |
| 6 | `ACCEPTED` | Còn lại. Tỷ giá: dùng bản ghi tỷ giá có `fx_date` gần nhất ≤ `fx_date` của giao dịch. HDFS chưa có bản ghi nào thì batch lỗi, job dừng; checkpoint chưa tiến nên không mất dữ liệu: chạy `make fx` rồi `make stream` lại (mục 6, #6, #7) | accepted |

Nhờ producer chỉ loại dòng không đọc được, mọi lỗi ngày, tiền đều hiện trong `rejected` và đối soát được trọn vẹn ở A7.

## 5. Bất biến (dùng cho kiểm thử và đối soát)

1. Trong một `run_id`, `event_id` là duy nhất trong mỗi tập dữ liệu.
2. Mỗi `event_id` có đúng 1 trạng thái cuối.
3. Số sự kiện Kafka logic của 1 `run_id` = accepted + fraud + rejected.
4. Số dòng CSV nguồn đã đọc = số sự kiện gửi Kafka + số dòng lỗi trong log producer.
5. `transactions.csv` công bố: `row_count` và tổng `amount_vnd` khớp `manifest.json`.
6. Chạy lại DAG với cùng cutoff và cùng dữ liệu nguồn cho cùng tập `event_id` và cùng tổng tiền.

## 6. Quy tắc nghiệp vụ đã chốt (M0 – 01/12/2026)

| # | Câu hỏi | Quyết định | Ảnh hưởng |
|---|---|---|---|
| 1 | Amount âm là lỗi hay hoàn tiền? | **Hoàn tiền**: accepted, giữ số âm. Tổng theo merchant là doanh thu ròng. B1 xác nhận lại trên CSV thật; nếu thấy số âm không phải hoàn tiền thì mở lại | Mục 3.4, 4 |
| 2 | `errors` khác null nhưng không fraud? | **Loại**: rejected `SOURCE_ERROR`, không cộng doanh thu (đề bài: "có lỗi thì không thành công") | Mục 4; câu 9 dùng rejected |
| 3 | `merchant_city` trống? | **Chấp nhận**: accepted, giữ null. Power BI hiển thị "(Không rõ)" | Mục 3.4, 3.7 |
| 4 | Thêm cột nghiệp vụ vào rejected / fraud? | **Có**, cả hai: `REJECTED_COLUMNS`, `FRAUD_COLUMNS` | Mục 3.5, 3.6; câu 4, 7, 9 |
| 5 | Danh sách `PUBLISHED_COLUMNS`? | `ACCEPTED_COLUMNS` + `ingestion_date`, `snapshot_id`, `snapshot_cutoff` | Mục 3.7; fixture A0, mô hình Power BI |
| 6 | Cuối tuần, ngày lễ không có tỷ giá mới? | **Dùng tỷ giá gần nhất** API trả về, ghi `source_published_at` thật | Mục 3.3, 4; đối soát tỷ giá |
| 7 | Spark không có tỷ giá của `fx_date` (cả API và scraping lỗi)? | **Bỏ pending_fx.** Dùng bản ghi `fx_date` gần nhất ≤ `fx_date` sự kiện; accepted ghi `fx_date` của bản ghi đã dùng. Chưa có bản ghi nào thì batch lỗi, job dừng, chạy `make fx` rồi `make stream` lại (checkpoint chưa tiến nên không mất dữ liệu). Spark phải đọc lại `reference/fx_rates` trong mỗi micro-batch | Mục 3.4, 4; A4, A5; bỏ A6 |

## 7. Quy trình thay đổi hợp đồng

1. Mở PR sửa **cả** `docs/DATA_CONTRACT.md` và `src/common/schemas.py`.
2. Ghi rõ: trường thêm / xóa / đổi kiểu, khối bị ảnh hưởng.
3. A duyệt bắt buộc. Người đọc tập dữ liệu bị đổi cũng phải duyệt.
4. Thay đổi không tương thích (xóa hoặc đổi kiểu trường) thì tăng `schema_version` và đổi topic sang `.v2`.
5. Đổi cột đầu ra của Spark thì xóa checkpoint tương ứng trong `/credit_card/checkpoints/`.
