# A7 · Đối soát giao dịch và snapshot

Rà soát ngày 14/12/2026 trên phiên demo `run_20261207_demo_110344` ngày 07/12. Nguồn là log producer, CSV đọc lại từ HDFS và ghi chú phát lại message của phiên demo trong `outputs/runtime/run_20261207_demo_110344/`.

## Kết quả theo run_id

| Điểm đối soát | Số giao dịch | Bằng chứng |
|---|---:|---|
| Producer đọc / gửi | 24 / 24 | `producer.log` ghi 24 dòng, 24 ID phân biệt, 0 dòng bỏ qua |
| Accepted | 23 | `accepted.csv`, 23 ID phân biệt, tổng 45.146.981 VND |
| Fraud | 0 | Không có part-file fraud trong kết quả demo |
| Rejected | 1 | `rejected.csv`, mã `SOURCE_ERROR` do `Technical Glitch` |
| Tổng đầu ra HDFS | 24 | 23 accepted + 0 fraud + 1 rejected. Không trùng ID hoặc giao giữa các nhánh |
| Snapshot D3 dựng lại | 23 | Manifest khớp số dòng và tổng 45.146.981 VND của accepted |

B9 đã được chạy trên dữ liệu lưu bằng điểm mở rộng `kafka_scanner` và HDFS giả. Tập ID đầu vào lấy từ log producer. Tập ID đầu ra lấy từ hai CSV đã đọc từ HDFS. Các tập khớp nhau, không thiếu hay thừa ID. Phiên 07/12 chạy producer trước khi Spark chốt offset `latest`, khiến dòng đầu chưa có trên HDFS. Sau khi phát lại nguyên message, cùng một ID xuất hiện hai lần trên đường gửi theo ghi chú demo, còn HDFS có một bản. Bản demo cũ dùng log văn bản trước B5, nên các bất biến của B9 dành cho JSONL chưa được thực thi.

## Kiểm tra tương thích A5 và D3

A5 ghi CSV trong `ingestion_date=.../batch_id=.../`. D3 trước đây chỉ tìm file trực tiếp trong thư mục ngày nên bỏ sót đầu ra A5. D3 hiện đọc cả part-file cũ và các thư mục có `batch_id` dạng số. Thư mục `.staging` đang ghi dở được bỏ qua. Test hồi quy kiểm tra cả ba trường hợp. Tổng cộng 62 bài test snapshot và B9 đã qua.

Snapshot D3 được dựng trên bản sao CSV bằng HDFS giả, với cutoff `2026-12-08T00:00:00+07:00`. Kết quả này xác minh xử lý và số liệu snapshot. Docker Engine gặp lỗi khởi động trong lần rà soát 14/12, nên cần xác minh lại bằng Kafka và HDFS đang chạy, gồm log B5, trước khi chốt nghiệm thu trực tiếp.
