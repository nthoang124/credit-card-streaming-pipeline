# Tài liệu thiết kế dự án xử lý giao dịch thẻ tín dụng

Phiên bản 1.1 · Ngày lập 08/11/2026 · Cập nhật 01/12/2026 · Hạn nộp dự kiến 08/12/2026

Thay đổi ở bản 1.1: bỏ OneDrive. Power BI Desktop đọc trực tiếp file CSV snapshot trên HDFS. Xem mục 10.

Tài liệu dùng chung cho bốn thành viên để triển khai và ghép các thành phần. Đây là thiết kế trước triển khai. Các tên topic, đường dẫn, schema, lịch chạy và cách xử lý ngoại lệ dưới đây là đề xuất của tài liệu. Nhóm cần thống nhất chúng trước khi viết các module phụ thuộc.

## 1. Mục tiêu và phạm vi

Mô phỏng giao dịch POS từ CSV, truyền qua Kafka, xử lý bằng PySpark Structured Streaming, lưu CSV trên Hadoop HDFS và phân tích bằng Power BI. Mỗi ngày Airflow tạo một file CSV snapshot trên HDFS, và Power BI Desktop đọc trực tiếp file này từ HDFS.

### Các quyết định đã chốt

| Nội dung | Quyết định |
|---|---|
| Nhóm | 4 thành viên, ký hiệu A, B, C, D |
| Tiến độ | Một tháng, hạn dự kiến 08/12/2026 |
| Hiện trạng | Người dùng xác nhận đã thử thành công các bước chuẩn bị và kết nối ban đầu |
| Tiền đầu vào | USD |
| Nguồn tỷ giá | Vietcombank |
| Loại tỷ giá | Mua chuyển khoản USD/VND |
| Ngày áp dụng | Ngày producer đọc dòng CSV, tính theo Asia/Bangkok |
| Ngày giao dịch gốc | Phục vụ phân tích theo ngày, tháng, năm và khung giờ |
| Nguồn báo cáo | File CSV snapshot trên HDFS, Power BI Desktop đọc qua WebHDFS |
| Tần suất xuất báo cáo | Airflow tạo snapshot hằng ngày. Người xem bấm Refresh trong Power BI Desktop để nạp bản mới nhất |
| OneDrive và Power BI Service | Không dùng (xem lý do ở mục 10) |
| Triển khai hiện tại | Chuẩn bị tài liệu, chưa viết mã |

### Yêu cầu từ đề

- Producer phát từng dòng CSV với khoảng nghỉ ngẫu nhiên từ 1 đến 5 giây.
- Spark tiếp nhận, lọc, chuẩn hóa và tính toán khi dữ liệu đến.
- Giao dịch có Is Fraud? = Yes bị loại khỏi luồng giao dịch thành công.
- Ngày hiển thị theo dd/mm/yyyy và giờ theo HH:mm:ss.
- Giữ thông tin thẻ, merchant, thành phố, ngày giờ và số tiền VND.
- Lấy tỷ giá qua API, dự phòng bằng web scraping.
- Lưu dữ liệu đã xử lý trên Hadoop.
- Thống kê số giao dịch và tổng giá trị theo merchant, ngày, tháng, năm.
- Dùng Power BI và Airflow để trực quan hóa, cập nhật hằng ngày.
- Phần phân tích (*) cần xác nhận phạm vi nghiệm thu với giảng viên.

## 2. Kiến trúc tổng thể

```mermaid
eo ngày
Vietcombank website dựphòng
HDFS giao dịch hợp lệ
HDFS dữ liệu loại và chờ tỷgiá
Airflow tạo snapshot CSV
HDFSreports/published/transactions.csv
Power BI Desktop
flowchart LR
    CSV[CSV nguồn] --> P[Kafka Producer]
    P --> K[Topic giao dịch]
    K --> S[Spark Structured Streaming]
    API[Vietcombank API] --> FX[Kho tỷ giá theo ngày]
    WEB[Vietcombank website dự phòng] --> FX
    FX --> S
    S --> OK[HDFS giao dịch hợp lệ]
    S --> AUDIT[HDFS dữ liệu loại và chờ tỷ giá]
    OK --> AF[Airflow tạo snapshot CSV]
    AF --> PUB[HDFS reports/published/transactions.csv]
    PUB -->|WebHDFS| BI[Power BI Desktop]
```

Producer và Spark chạy liên tục trong phiên mô phỏng. Airflow điều phối công việc định kỳ như lấy tỷ giá và tạo snapshot báo cáo trên HDFS. Airflow không khởi động lại Spark mỗi ngày như một bước xuất báo cáo.

Luồng báo cáo cập nhật theo ngày. Khả năng xử lý gần thời gian thực được chứng minh ở Kafka, Spark và HDFS. Các phân tích (*) cần được xác nhận về cách trình diễn thời gian thực nếu giảng viên yêu cầu.

## 3. Trách nhiệm các thành phần

| Thành phần | Đầu vào | Đầu ra | Chủ trì |
|---|---|---|---|
| Producer | CSV và cấu hình phát lại | Sự kiện JSON trong Kafka | B |
| Dịch vụ tỷ giá | API hoặc trang Vietcombank | Bản ghi tỷ giá theo ngày áp dụng | B |
| Spark | Sự kiện Kafka và bảng tỷ giá | Giao dịch hợp lệ, dữ liệu bị loại, dữ liệu chờ | A |
| HDFS | Kết quả Spark và snapshot | CSV cùng metadata của từng lô | D |
| Airflow | Dữ liệu HDFS đã commit | Snapshot CSV công bố trên HDFS, manifest, trạng thái chạy | D |
| Power BI | Snapshot CSV trên HDFS qua WebHDFS | Mô hình, chỉ số và báo cáo | C |

A phụ trách tích hợp và thống nhất hợp đồng dữ liệu. C và D cùng nghiệm thu kết nối HDFS–Power BI.

## 4. Quy ước dữ liệu chung

- Tên trường kỹ thuật dùng snake_case.
- CSV dùng UTF-8, dấu phẩy, một dòng header. Trường chứa dấu phẩy hoặc xuống dòng phải được quote đúng chuẩn CSV.
- JSON dùng UTF-8 và schema_version bằng 1.
- ID, mã thẻ, mã merchant và ZIP dùng chuỗi để giữ số 0 đầu.
- Tiền và tỷ giá dùng số thập phân chính xác trong xử lý. JSON truyền tiền dưới dạng chuỗi thập phân.
- Ngày kỹ thuật dùng YYYY-MM-DD. Timestamp kỹ thuật dùng ISO 8601 với offset.
- Ngày và giờ hiển thị xuất thêm trường dd/mm/yyyy và HH:mm:ss.
- CSV xuất số tiền dạng thập phân, không có ký hiệu tiền, không có phân cách hàng nghìn.
- Quy tắc làm tròn đề xuất là HALF_UP đến đồng VND cho mỗi giao dịch. Tổng báo cáo cộng các giá trị đã làm tròn.
- Trường bắt buộc thiếu hoặc sai định dạng phải có lý do loại rõ ràng.
- Schema thay đổi phải được A, B, C, D rà soát trước khi ghép luồng.

Ngày giờ giao dịch gốc trong CSV chưa có múi giờ. Giữ nguyên ý nghĩa thời gian nguồn để phân tích, không tự dịch sang giờ Việt Nam. Asia/Bangkok chỉ được dùng cho thời điểm đọc và lịch vận hành.

## 5. CSV nguồn

Header theo đề bài:

```text
User,Card,Year,Month,Day,Time,Amount,Use Chip,Merchant Name,Merchant City,Merchant State,Zip,MCC,Errors?,Is Fraud?
```

| Trường nguồn | Kiểu chuẩn hóa | Quy tắc |
|---|---|---|
| User, Card | string | Không ép thành số |
| Year, Month, Day | integer | Ghép thành ngày lịch hợp lệ |
| Time | string | Hỗ trợ HH:mm và HH:mm:ss, bổ sung giây 00 nếu thiếu |
| Amount | decimal(20,2) | USD, bỏ ký hiệu $ nếu có và kiểm tra định dạng |
| Use Chip | string | Giữ thông tin nguồn |
| Merchant Name | string | Giữ nguyên mã hoặc tên, không tự suy diễn |
| Merchant City, Merchant State | string | Giữ giá trị, ghi nhận thiếu dữ liệu |
| Zip, MCC | string | Giữ số 0 đầu |
| Errors? | string hoặc null | Chuỗi rỗng chuyển thành null |
| Is Fraud? | boolean | Yes thành true, No thành false, giá trị khác là lỗi |

Cần kiểm tra CSV thật để xác nhận quy ước dấu phân cách Amount, giá trị âm, giá trị thiếu, thành phố giao dịch trực tuyến và ý nghĩa Card. Card có thể chỉ là mã thẻ nội bộ.

Thiết kế đề xuất coi Amount âm là dữ liệu chờ rà soát cho đến khi xác nhận đó là hoàn tiền. Trường Errors? có nội dung được đưa vào nhóm giao dịch lỗi, không cộng doanh thu. Đây là quy tắc bổ sung cần nhóm xác nhận vì đề chỉ nêu rõ việc loại fraud.

## 6. Hợp đồng Producer → Kafka

### Topic và cách phát

| Thuộc tính | Đề xuất |
|---|---|
| Topic | credit_card.transactions.v1 |
| Message key | user_id + card_id |
| Message value | JSON theo schema dưới đây |
| Chu kỳ | Ngẫu nhiên 1–5 giây cho mỗi dòng |
| Thứ tự | Giữ thứ tự đọc trong một phiên producer |
| Lỗi gửi | Retry có giới hạn và log lỗi, giữ nguyên event_id |

### Schema sự kiện

| Trường | Kiểu | Ý nghĩa |
|---|---|---|
| schema_version | integer | Phiên bản hợp đồng |
| event_id | string | ID ổn định cho một dòng trong một phiên phát |
| run_id | string | Phiên phát lại dữ liệu |
| source_file_id | string | Dấu vân tay nội dung file nguồn |
| source_row_number | integer | Dòng dữ liệu, bắt đầu từ 1 và bỏ header |
| read_at | timestamp | Thời điểm đọc dòng, có offset +07:00 |
| fx_date | date | Ngày rút từ read_at tại Asia/Bangkok |
| transaction_date | date | Ngày giao dịch gốc |
| transaction_time | string | Giờ giao dịch gốc đã đủ giây |
| user_id, card_id | string | Người dùng và thẻ |
| amount_usd | string decimal | Số tiền USD |
| use_chip | string | Hình thức dùng thẻ |
| merchant_name, merchant_city | string | Merchant và thành phố |
| merchant_state, zip, mcc | string hoặc null | Thuộc tính bổ sung |
| errors | string hoặc null | Lỗi nguồn |
| is_fraud | boolean | Nhãn gian lận có sẵn |

event_id được tạo xác định từ run_id, source_file_id và source_row_number. Retry cùng một sự kiện giữ event_id, read_at và fx_date. Một lần chạy mô phỏng mới dùng run_id mới. Báo cáo mặc định lọc một run_id để tránh cộng nhiều lần phát lại toàn bộ CSV.

Dòng CSV không parse được ghi vào nhật ký lỗi producer cùng số dòng và lý do. Không bỏ qua lỗi âm thầm.

## 7. Hợp đồng tỷ giá

| Trường | Kiểu | Ý nghĩa |
|---|---|---|
| fx_date | date | Ngày áp dụng trong hệ thống |
| base_currency | string | USD |
| quote_currency | string | VND |
| rate_type | string | buy_transfer |
| rate | decimal(20,6) | VND cho một USD, phải lớn hơn 0 |
| source | string | vietcombank |
| retrieval_method | string | api hoặc scraping |
| fetched_at | timestamp | Thời điểm lấy dữ liệu |
| source_published_at | timestamp hoặc null | Thời điểm nguồn công bố nếu có |
| source_reference | string | URL hoặc định danh nguồn |

### Chính sách theo ngày

1. Lấy tỷ giá khi bắt đầu phiên nếu chưa có bản ghi của ngày đọc.
2. Airflow lấy hoặc kiểm tra bản ghi tỷ giá vào đầu ngày.
3. Ưu tiên API. Khi API lỗi, timeout hoặc trả sai cấu trúc, chuyển sang scraping.
4. Dùng bản ghi hợp lệ đầu tiên làm tỷ giá chung của ngày, lưu bất biến để đối soát.
5. Khi cả hai cách lỗi và chưa có tỷ giá ngày đó, chuyển giao dịch hợp lệ sang pending_fx.
6. Khi có tỷ giá, xử lý lại pending_fx bằng event_id cũ.
7. Không tự thay tỷ giá thiếu bằng 0 hoặc đổi ngày áp dụng.

Cuối tuần, tỷ giá đang được Vietcombank công bố tại ngày đọc có thể mang thời điểm cập nhật cũ. Lưu cả fx_date và source_published_at để giải thích. Nhóm cần xác nhận chính sách dùng bản công bố mới nhất hiện có trong trường hợp này.

## 8. Hợp đồng Kafka → Spark → HDFS

Spark kiểm tra schema, phân loại fraud và lỗi dữ liệu, chuẩn hóa trường, ghép tỷ giá theo fx_date rồi tính amount_vnd. Dùng checkpoint bền vững và event_id để kiểm soát xử lý lại.

### CSV giao dịch thành công

| Trường | Kiểu logic | Bắt buộc |
|---|---|---|
| event_id, run_id | string | Có |
| source_file_id, source_row_number | string, integer | Có |
| user_id, card_id | string | Có |
| transaction_date | date ISO | Có |
| transaction_date_display | string dd/mm/yyyy | Có |
| transaction_time | string HH:mm:ss | Có |
| read_at, processed_at | timestamp | Có |
| fx_date | date ISO | Có |
| merchant_name, merchant_city | string | Có |
| merchant_state, zip, mcc, use_chip | string | Khi nguồn có |
| amount_usd | decimal(20,2) | Có |
| fx_rate | decimal(20,6) | Có |
| amount_vnd | decimal(24,0) | Có |
| fx_source, fx_rate_type | string | Có |

amount_vnd = round_half_up(amount_usd × fx_rate, 0).

Ví dụ kiểm thử dùng tỷ giá giả định 25.000 VND/USD. Giao dịch 10 USD có ngày gốc 15/03/2020, đọc ngày 08/11/2026, có amount_vnd 250.000. Báo cáo nhóm giao dịch vào tháng 03/2020 và bản ghi tỷ giá mang fx_date 2026-11-08. Con số này chỉ phục vụ kiểm thử.

### Các tập dữ liệu khác

| Tập | Nội dung | Sử dụng |
|---|---|---|
| rejected | event_id, run_id, dữ liệu nguồn, reason_code, processed_at | Đối soát và phân tích lỗi |
| fraud_audit | event_id, run_id, ngày giờ, merchant, city, user và nhãn fraud | Phân tích phần (*) |
| pending_fx | Sự kiện hợp lệ đang thiếu tỷ giá | Xử lý bù |
| fx_rates | Các bản ghi tỷ giá | Tra cứu và kiểm toán |

Fraud dừng ở nhánh audit và không được tính vào tập giao dịch thành công. Mỗi sự kiện chỉ có một trạng thái nghiệp vụ cuối cùng. Khi pending_fx chuyển thành accepted phải cập nhật hoặc suy ra trạng thái cuối, tránh tính đồng thời ở cả hai nhóm.

Các reason_code đề xuất gồm INVALID_SCHEMA, INVALID_DATE, INVALID_AMOUNT, SOURCE_ERROR và FRAUD. Thiếu tỷ giá là trạng thái chờ, không phải lỗi nguồn.

## 9. Tổ chức HDFS

```text
/credit_card/
  reference/fx_rates/fx_date=YYYY-MM-DD/
  processed/accepted/run_id=.../ingestion_date=YYYY-MM-DD/
  audit/rejected/run_id=.../
  audit/fraud/run_id=.../
  pending/fx/run_id=.../
  checkpoints/transactions_v1/
  reports/staging/snapshot_id=.../
  reports/snapshots/snapshot_id=.../
  reports/published/transactions.csv
  reports/published/manifest.json
```

reports/snapshots giữ lịch sử từng lần xuất để truy vết. reports/published luôn chứa đúng một bản mới nhất, tại đường dẫn cố định mà Power BI đọc.

ingestion_date là ngày hệ thống đọc dữ liệu. Power BI dùng transaction_date để phân tích nghiệp vụ. Các file CSV có thể được Spark ghi thành nhiều part-file. Airflow chỉ đọc các file đã commit, bỏ qua thư mục checkpoint và metadata.

Bản xuất cho Power BI chứa cả run_id và các trường partition cần dùng, kể cả khi thông tin đó chỉ nằm trong đường dẫn HDFS.

## 10. Airflow → HDFS snapshot → Power BI

### Lý do không dùng OneDrive

Đề yêu cầu Power BI đọc dữ liệu CSV từ Hadoop. Vì vậy Power BI Desktop đọc trực tiếp file snapshot trên HDFS qua connector Hadoop File (HDFS), connector này dùng WebHDFS.

Phương án cũ đi qua OneDrive và Power BI Service. Nhóm bỏ phương án này vì nó cần đăng ký Azure app, có thể cần license Power BI Pro, và thêm các bước upload, công bố, gọi API refresh. Đó là nhiều điểm có thể lỗi, trong khi thời gian còn lại ít.

Đánh đổi: Power BI Desktop không tự refresh theo lịch. Airflow bảo đảm mỗi ngày trên HDFS có một snapshot mới đã được kiểm tra. Người xem bấm Refresh trong Power BI Desktop để nạp snapshot đó.

### Lịch đề xuất

- Job tỷ giá chạy lúc 00:05 mỗi ngày theo Asia/Bangkok, đồng thời hỗ trợ lấy khi bắt đầu mô phỏng.
- Job báo cáo chạy lúc 00:30, lấy mốc cutoff cố định theo ngày xử lý.
- Chạy thủ công khi demo bằng cùng một quy trình.
- Mỗi lần chạy có snapshot_id riêng để truy vết.
- DAG báo cáo đặt max_active_runs = 1 để chỉ một lần xuất bản chạy tại một thời điểm.

### Các bước DAG báo cáo

1. Xác định run_id, cutoff và danh sách dữ liệu HDFS đã commit.
2. Đọc giao dịch accepted đến cutoff, loại trùng theo event_id.
3. Tạo snapshot tích lũy của phiên, gồm toàn bộ dữ liệu hợp lệ đến cutoff.
4. Kiểm tra schema, event_id duy nhất, số dòng và tổng VND.
5. Ghi đúng một file CSV (không chia part-file) và manifest.json vào reports/staging/snapshot_id=.../.
6. Chép snapshot sang reports/snapshots/snapshot_id=.../ để lưu lịch sử.
7. Công bố vào reports/published/ bằng thao tác đổi tên trên HDFS: đổi file đang công bố thành transactions.prev.csv, rồi đổi file mới thành transactions.csv. Bước sau lỗi thì khôi phục từ transactions.prev.csv. Làm tương tự với manifest.json.
8. Đọc lại file đã công bố và đối chiếu số dòng, tổng VND với manifest.
9. Chỉ ghi trạng thái thành công khi các bước bắt buộc đều thành công.

Snapshot tích lũy giúp cập nhật giao dịch được xử lý bù sau khi có tỷ giá. Đầu ra được thay thế đầy đủ mỗi lần xuất. Chạy lại cùng cutoff phải cho cùng tập event_id và cùng tổng tiền khi dữ liệu nguồn không đổi.

### Quy chuẩn xuất bản

| Mục | Đề xuất |
|---|---|
| Thư mục công bố | /credit_card/reports/published/ |
| File dữ liệu | transactions.csv, đúng một file |
| CSV | UTF-8, một header, các cột cố định, có thêm cột snapshot_id và snapshot_cutoff |
| Manifest | manifest.json gồm snapshot_id, run_id, cutoff, schema_version, row_count, total_amount_vnd, checksum, published_at |
| Cơ chế lỗi | Giữ nguyên file đã công bố gần nhất, ghi lỗi và cho phép retry |
| Chạy đồng thời | Một job xuất bản tại một thời điểm |

Power BI chỉ đọc reports/published/transactions.csv, không đọc staging hay thư mục Spark. Manifest không nạp vào bảng giao dịch. Cột snapshot_id và snapshot_cutoff có trong CSV để báo cáo hiển thị đang xem bản nào.

### Kết nối Power BI Desktop với HDFS

- Get Data → Hadoop File (HDFS). Server là địa chỉ WebHDFS của NameNode, ví dụ http://:9870 với Hadoop 3. Trong danh sách file trả về, chỉ lọc lấy /credit_card/reports/published/transactions.csv, không gộp cả thư mục.
- Khi đọc, WebHDFS chuyển hướng sang DataNode theo hostname, mặc định qua cổng 9864. Nếu Hadoop chạy trong Docker hoặc WSL, máy chạy Power BI phải phân giải được hostname đó (ví dụ thêm vào file hosts của Windows) và truy cập được cổng đó. D cần kiểm tra điểm này sớm.
- Đặt kiểu dữ liệu thủ công, không dùng tự nhận kiểu. merchant_name, user_id, card_id, zip, mcc là Text. merchant_name là mã số 64-bit có thể âm, nếu để kiểu số sẽ mất độ chính xác và gộp nhầm merchant. amount_usd, fx_rate, amount_vnd là Decimal. transaction_date là Date.
- Cập nhật: sau khi DAG chạy thành công, bấm Refresh trong Power BI Desktop. Báo cáo hiển thị snapshot_id và snapshot_cutoff để đối chiếu với manifest.

## 11. Mô hình và báo cáo Power BI

### Mô hình đề xuất

- FactTransactions chứa dữ liệu giao dịch accepted, một dòng cho một event_id trong phiên.
- DimDate sinh từ khoảng transaction_date của dữ liệu.
- DimMerchant và DimCity có thể bổ sung khi mô hình cần tách bảng.
- Các quan hệ và kiểu dữ liệu phải được kiểm tra để tránh nhân số dòng.

### Chỉ số tối thiểu

| Chỉ số | Định nghĩa |
|---|---|
| Số giao dịch thành công | Số event_id duy nhất trong accepted |
| Tổng giá trị VND | Tổng amount_vnd của accepted |
| Tổng USD | Tổng amount_usd của accepted, phục vụ đối soát |
| Giá trị trung bình | Tổng VND / số giao dịch thành công |
| Ngày giao dịch | transaction_date gốc |
| Thời điểm xử lý | read_at và processed_at |

Trang tổng quan có số giao dịch, tổng VND, top merchant và bộ lọc run_id, ngày, tháng, năm. Trang phân tích có phân bố theo giờ, thành phố và ngày trong tuần. Ghi rõ thời điểm snapshot gần nhất.

### Phần phân tích (*)

| Câu hỏi đề bài | Dữ liệu cần |
|---|---|
| Giờ cao điểm và giờ bất thường | Giờ gốc và số giao dịch |
| Thành phố có giá trị cao, liên hệ dân số/vị trí | Thành phố và số tiền, nguồn dân số/vị trí riêng nếu phân tích |
| Merchant có số lượng/giá trị cao nhất | Merchant, event_id, amount_vnd |
| Tỷ lệ fraud theo thành phố/merchant | Tổng sự kiện và số fraud trước lọc |
| Người dùng giao dịch liên tiếp | user_id và thời gian gốc |
| Giao dịch giá trị lớn theo giờ/nơi | Amount, thời gian, merchant/city |
| Xu hướng fraud | Nhãn fraud và các chiều phân tích |
| Ngày thường so với cuối tuần | transaction_date |
| Người dùng nhiều lỗi hoặc fraud | user_id, errors, is_fraud |
| Đề xuất cải tiến | Kết quả phân tích có số liệu |

Tỷ lệ fraud = số sự kiện fraud / tổng sự kiện có nhãn fraud hợp lệ trong cùng phạm vi. Không lấy mẫu số chỉ gồm accepted. Ngưỡng “giá trị lớn”, “liên tiếp” và “bất thường” phải ghi rõ trong báo cáo. Phân tích tương quan dân số cần nguồn bổ sung, không suy ra dân số từ CSV.

## 12. Cấu trúc thư mục dự án đề xuất

Các đường dẫn dưới đây mô tả tổ chức tương lai, chưa yêu cầu tạo các module.

```text
credit_card_project/
  README.md
  docs/
    PROJECT_DOCS.md
    data_dictionary.md
    demo_checklist.md
  configs/
    example.env
    pipeline.yaml
  infrastructure/
    kafka/
    hadoop/
    airflow/
  src/
    producer/
    exchange_rate/
    streaming/
    export/
  dags/
  schemas/
    transaction_event_v1.json
    accepted_transactions_v1.json
    fx_rate_v1.json
  data/
    samples/
    fixtures/
  tests/
    producer/
    exchange_rate/
    streaming/
    export/
    integration/
  powerbi/
    credit_card_report.pbix
  scripts/
  outputs/
  .gitignore
```

README hướng dẫn chạy dự án. PROJECT_DOCS là chuẩn thiết kế chung. Các schema mô tả hợp đồng cho việc kiểm tra đầu vào/đầu ra. fixtures chứa mẫu có kết quả mong đợi. outputs chứa tài liệu và bằng chứng nghiệm thu.

CSV dữ liệu lớn, file bí mật, token, checkpoint, log và dữ liệu runtime không đưa vào Git. configs/example.env chỉ chứa tên biến và giá trị mẫu.

## 13. Cấu hình và vận hành

| Nhóm cấu hình | Nội dung |
|---|---|
| Producer | Đường dẫn CSV, run_id, Kafka bootstrap, topic, khoảng nghỉ |
| Spark | Kafka topic, HDFS base path, checkpoint path, timezone, schema version |
| Tỷ giá | URL API, URL scraping, timeout, số lần retry, loại tỷ giá |
| Airflow | Lịch chạy, cutoff, đường dẫn HDFS staging, snapshots và published |
| Power BI | URL WebHDFS của NameNode, đường dẫn file published, ánh xạ hostname DataNode |
| Quyền truy cập | Thông tin xác thực qua môi trường hoặc connection của Airflow |

Chốt và ghi phiên bản thực tế của Java, Python, Kafka, Spark, Hadoop, Airflow và Power BI sau khi xác nhận môi trường đã test. Đảm bảo Kafka connector của Spark tương thích đúng phiên bản Spark và Scala.

### Trình tự chạy demo

1. Kiểm tra Kafka, HDFS, Airflow, và kiểm tra WebHDFS truy cập được từ máy chạy Power BI.
2. Chuẩn bị tỷ giá của ngày đọc hoặc xác nhận cơ chế chờ.
3. Khởi động Spark với checkpoint dành cho phiên.
4. Khởi động producer với run_id đã chọn.
5. Theo dõi dữ liệu accepted, rejected và pending.
6. Chạy DAG xuất báo cáo với cutoff rõ ràng.
7. Mở Power BI Desktop, bấm Refresh, đối soát số liệu với manifest.json.
8. Dừng producer trước, chờ Spark xử lý hết dữ liệu đã gửi, rồi dừng Spark.

## 14. Kiểm thử và nghiệm thu

| Ca kiểm thử | Kết quả mong đợi | Chủ trì |
|---|---|---|
| Producer đọc CSV | Đúng số dòng, khoảng nghỉ 1–5 giây, ID ổn định khi retry | B |
| Giao dịch hợp lệ | Có một bản ghi accepted với đủ trường | A |
| Fraud Yes | Không vào accepted, có dữ liệu audit | A |
| Sai ngày hoặc số tiền | Có bản ghi lỗi với reason_code | A |
| Ngày lịch sử, đọc hôm nay | Phân tích theo ngày gốc, tỷ giá theo ngày đọc | A, B |
| Phiên chạy qua nửa đêm | Dòng đọc sau 00:00 dùng fx_date mới | B |
| API tỷ giá lỗi | Scraping lấy đúng mua chuyển khoản USD/VND | B |
| Cả hai nguồn lỗi | Chờ tỷ giá, xử lý bù khi dữ liệu có lại | A, B |
| Retry producer/Spark | Không tăng số giao dịch logic trong snapshot | A, B |
| Xuất dữ liệu trùng | Snapshot chỉ có một dòng mỗi event_id | D |
| DAG chạy lại | Cùng dữ liệu nguồn cho cùng số lượng và tổng tiền | D |
| Công bố lỗi giữa chừng | transactions.csv vẫn là snapshot hoàn chỉnh gần nhất, DAG ghi lỗi và retry được | D |
| Power BI đọc HDFS | Desktop đọc được file published qua WebHDFS, merchant_name giữ đúng giá trị Text | C, D |
| Hai lô liên tiếp | Lô thứ hai xuất hiện sau khi bấm Refresh, snapshot_id khớp manifest | C, D |
| Thống kê ngày/tháng/năm | Khớp bảng đối chiếu tính tay | C |
| Tổng duyệt | Một thành viên khác chạy lại được theo README | Cả nhóm |

Đối soát cùng một run_id và cutoff. Đếm event_id duy nhất, phân biệt số lần delivery Kafka với số sự kiện logic. Tổng sự kiện parse hợp lệ phải được giải thích bằng các nhóm trạng thái cuối accepted, fraud, lỗi và pending. Dòng CSV không parse được đối soát riêng trong log producer.

## 15. Phân công và mốc tích hợp

| Người | Trách nhiệm chính | Bàn giao cho |
|---|---|---|
| A | Spark, schema chung, tích hợp, đối soát | C và D nhận CSV accepted |
| B | Producer, tỷ giá API và scraping | A nhận sự kiện và bảng tỷ giá |
| C | Power BI, số liệu tính tay, phân tích | A và D nhận yêu cầu báo cáo |
| D | HDFS, Airflow, snapshot công bố, WebHDFS cho Power BI | A và C nhận đường dẫn, lịch và log |

- Bắt đầu bằng A làm xử lý dữ liệu mẫu, B làm producer và tỷ giá, C dựng mô hình từ CSV mẫu, D dựng DAG từ CSV mẫu.
- 14/11 hoàn thành hợp đồng dữ liệu và bản triển khai riêng của từng thành phần.
- 21/11 chạy luồng đầu cuối với dữ liệu nhỏ và tỷ giá kiểm thử.
- 28/11 nghiệm thu tỷ giá thật, lịch cập nhật và hai lô liên tiếp.
- 05/12 tổng duyệt tài liệu, demo và vấn đáp.
- 08/12 nộp bài theo hạn chính thức được lớp xác nhận.

Chi tiết task theo file Product Backlog/Tasks trong outputs. Trạng thái hoàn thành ở bảng kế hoạch phản ánh xác nhận của người dùng, chưa phải kết quả kiểm tra mã nguồn trong tài liệu này.

## 16. Quy trình làm việc nhóm

Mỗi task có một người chịu trách nhiệm chính, đầu ra và tiêu chí nghiệm thu. Thành viên bàn giao kèm mẫu dữ liệu và cách kiểm tra. Khi thay đổi schema, ghi rõ trường thêm/xóa, ảnh hưởng đến các khối và phiên bản hợp đồng.

Mỗi ngày cập nhật trạng thái task, việc vướng và người cần phối hợp. Mỗi tuần có một buổi ghép luồng. Lỗi tích hợp phải được ghi kèm run_id, event_id hoặc snapshot_id để tìm lại.

Một task hoàn thành khi chạy được qua đầu vào bình thường, có bằng chứng đúng tiêu chí, người nhận kiểm tra được và tài liệu liên quan đã cập nhật.

## 17. Các điểm cần xác nhận khi triển khai

| Điểm cần chốt | Người xử lý | Ảnh hưởng |
|---|---|---|
| CSV thật và ý nghĩa Amount âm, Errors?, Card | A, B | Phân loại và schema |
| Power BI Desktop kết nối WebHDFS (hostname DataNode, cổng) | C, D | Nghiệm thu báo cáo |
| Phiên bản công nghệ, cấu hình máy và cách chạy | D | Tái lập môi trường |
| Phạm vi và cách demo phần (*) | A | Audit dữ liệu và báo cáo nâng cao |
| Chính sách tỷ giá cuối tuần | A, B | Khả năng đối soát |
| Danh sách cột bắt buộc khi nguồn thiếu city | A, C | Chất lượng dữ liệu |
| Hạn nộp chính thức | A | Mốc bàn giao |

## 18. Nguồn và căn cứ

- Đề thực hành CSC17106, HD10, trang 1–2, file “TH #9  #10- CSC17106 – XLDLTT - Kafka - PySpark Streaming - Hadoop - Power BI - Air Flow.pdf” do người dùng cung cấp.
- Các quyết định nhóm chốt ngày 08/11/2026 về tỷ giá tại thời điểm đọc, USD, Vietcombank và nhóm bốn người.
- Quyết định ngày 01/12/2026: bỏ OneDrive, Power BI Desktop đọc trực tiếp HDFS.
- Các hợp đồng, tên trường, đường dẫn, chính sách retry, snapshot và lịch giờ cụ thể là đề xuất thiết kế của tài liệu, cần rà soát cùng nhóm khi triển khai.

