# Fixture A0 cho Power BI và snapshot HDFS

`accepted_sample.csv` gồm 50 dòng dữ liệu giả lập theo đúng thứ tự 26 cột trong `PUBLISHED_COLUMNS`. Mỗi phiên có một dòng lặp nguyên bản để kiểm tra loại trùng theo `event_id`. Tỷ giá giả định là 25.000 VND/USD.

| Phiên (`run_id`) | Số dòng CSV | Số giao dịch sau loại trùng | Tổng VND sau loại trùng |
|---|---:|---:|---:|
| `run_20261202_090000_a0aa01` | 25 | 24 | 14.087.500 |
| `run_20261203_090000_a0aa02` | 25 | 24 | 16.837.500 |
| Cả hai phiên | 50 | 48 | 30.925.000 |

Tổng VND là giá trị ròng, đã trừ khoản hoàn tiền trong mỗi phiên. Dữ liệu có giao dịch từ năm 2022 đến 2024, mã merchant âm, ZIP bắt đầu bằng số 0, thành phố trống và giao dịch `ONLINE` có bang trống.

Hai phiên phát lại hai file nguồn khác nhau (`source_file_id` lần lượt là `9ec00eaacc76fb04` và `1c97ad566dc47cf9`), nên cùng `source_row_number` có số tiền khác nhau là hợp lệ. `event_id` = 24 ký tự hex đầu của `sha256("<run_id>:<source_file_id>:<source_row_number>")`.

Ngày giao dịch có cả ngày ≤ 12 (đọc nhầm dd/mm thành mm/dd vẫn ra ngày hợp lệ) và ngày > 12 (đọc nhầm sẽ lỗi hoặc lệch tháng), gồm ngày nhuận `29/02/2024` và ngày cuối tháng `31/01/2024`, `31/07/2022`. Kiểm tra `transaction_date_display` của các dòng này hiển thị đúng ngày và tháng.

Có 8 merchant (3 mã âm) và các city Boston, New York, Newark, Chicago, Seattle, Portland, `ONLINE` cùng city rỗng. Merchant và city không trùng nhau một-một: `-8039139503166257571` có ở Boston và New York, `10485762` ở Seattle và Portland OR, `-6160036380778658394` vừa có cửa hàng vừa bán `ONLINE`, Boston có hai merchant. Portland có ở cả bang ME và OR, nên khi gộp theo city cần gộp kèm `merchant_state`.

Bảng đối chiếu sau loại trùng `event_id`, theo merchant (cùng mapping cho hai phiên):

| `merchant_name` | Phiên 01: số GD | Phiên 01: VND | Phiên 02: số GD | Phiên 02: VND |
|---|---:|---:|---:|---:|
| `-8039139503166257571` | 2 | 650.000 | 2 | 900.000 |
| `10485762` | 3 | 668.750 | 3 | 793.750 |
| `10485763` | 4 | 2.425.000 | 4 | 2.925.000 |
| `10485764` | 4 | 2.550.000 | 4 | 3.050.000 |
| `-4282466774399734331` | 3 | 1.975.000 | 3 | 2.350.000 |
| `2027553650310142703` | 2 | 1.400.000 | 2 | 1.650.000 |
| `7146261575483431386` | 2 | 1.431.250 | 2 | 1.681.250 |
| `-6160036380778658394` | 4 | 2.987.500 | 4 | 3.487.500 |

Theo tháng của `transaction_date` (cộng lại theo năm để có tổng năm):

| Tháng | Phiên 01: số GD | Phiên 01: VND | Phiên 02: số GD | Phiên 02: VND |
|---|---:|---:|---:|---:|
| 2022-01 | 4 | 1.237.500 | 4 | 1.737.500 |
| 2022-07 | 4 | 900.000 | 4 | 1.150.000 |
| 2023-01 | 4 | 2.237.500 | 4 | 2.737.500 |
| 2023-07 | 4 | 2.737.500 | 4 | 3.237.500 |
| 2024-01 | 3 | 2.381.250 | 3 | 2.756.250 |
| 2024-02 | 1 | 856.250 | 1 | 981.250 |
| 2024-07 | 4 | 3.737.500 | 4 | 4.237.500 |

- **C · Power BI.** Nạp CSV, đặt các cột định danh và mã như `merchant_name`, `zip`, `card_id` thành Text trước bước tự động đổi kiểu. Loại trùng `event_id` và dùng `transaction_date` cho bộ lọc ngày, tháng, năm. Đối chiếu từng phiên bằng bảng trên.
- **D · Snapshot HDFS.** Lấy `ingestion_date` và `run_id` để tạo đường dẫn partition theo mục 3.4 của hợp đồng dữ liệu. Khi tạo part-file, dùng header `ACCEPTED_COLUMNS` và đặt hai bản sao của một `event_id` ở hai part-file cùng partition để thử loại trùng khi gộp. Chọn một `run_id` mỗi lần xuất, dùng cutoff như trong mẫu và để logic xuất sinh `snapshot_id` cùng `snapshot_cutoff`. Đối chiếu `row_count` và `total_amount_vnd` trong manifest với hàng tương ứng.
