# Fixture A0 cho Power BI và snapshot HDFS

`accepted_sample.csv` gồm 50 dòng dữ liệu giả lập theo đúng thứ tự 26 cột trong `PUBLISHED_COLUMNS`. Mỗi phiên có một dòng lặp nguyên bản để kiểm tra loại trùng theo `event_id`. Tỷ giá giả định là 25.000 VND/USD.

| Phiên (`run_id`) | Số dòng CSV | Số giao dịch sau loại trùng | Tổng VND sau loại trùng |
|---|---:|---:|---:|
| `run_20261202_090000_a0aa01` | 25 | 24 | 14.087.500 |
| `run_20261203_090000_a0aa02` | 25 | 24 | 16.837.500 |
| Cả hai phiên | 50 | 48 | 30.925.000 |

Tổng VND là giá trị ròng, đã trừ khoản hoàn tiền trong mỗi phiên. Dữ liệu có giao dịch từ năm 2022 đến 2024, mã merchant âm, ZIP bắt đầu bằng số 0, thành phố trống và giao dịch `ONLINE` có bang trống.

- **C · Power BI.** Nạp CSV, đặt các cột định danh và mã như `merchant_name`, `zip`, `card_id` thành Text trước bước tự động đổi kiểu. Loại trùng `event_id` và dùng `transaction_date` cho bộ lọc ngày, tháng, năm. Đối chiếu từng phiên bằng bảng trên.
- **D · Snapshot HDFS.** Lấy `ingestion_date` và `run_id` để tạo đường dẫn partition theo mục 3.4 của hợp đồng dữ liệu. Khi tạo part-file, dùng header `ACCEPTED_COLUMNS` và đặt hai bản sao của một `event_id` ở hai part-file cùng partition để thử loại trùng khi gộp. Chọn một `run_id` mỗi lần xuất, dùng cutoff như trong mẫu và để logic xuất sinh `snapshot_id` cùng `snapshot_cutoff`. Đối chiếu `row_count` và `total_amount_vnd` trong manifest với hàng tương ứng.
