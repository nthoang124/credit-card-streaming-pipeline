# Báo cáo Power BI (C1, C3, C4)

File báo cáo: mở `powerbi/credit_card_report.pbip` bằng Power BI Desktop rồi bấm **Refresh** (dự án dạng PBIP, mô hình lưu bằng TMDL nên Git so sánh được; các mục 1–4 dưới đây đã có sẵn trong đó). Nếu repo không nằm ở `D:\credit-card-streaming-pipeline`, sửa đường dẫn ở bước `Nguon` (Transform data → FactTransactions → Advanced Editor). Bảng đối chiếu: [`bang_tinh_tay_C2.xlsx`](bang_tinh_tay_C2.xlsx).

Thứ tự làm: dựng mô hình trên dữ liệu mẫu (bước 1–4), kiểm tra khớp bảng tính tay (bước 5), rồi đổi nguồn sang HDFS (bước 6).

## 1. Nạp dữ liệu: bảng `FactTransactions`

Home → **Get Data → Blank Query** → **Advanced Editor**, dán đoạn dưới, đổi đường dẫn nếu repo không ở `D:\`. Đổi tên query thành `FactTransactions`.

```powerquery
let
    // C1, C3: dữ liệu mẫu A0. C4: thay 2 dòng Nguon/FileCsv bằng đoạn ở mục 6
    Nguon = File.Contents("D:\credit-card-streaming-pipeline\data\fixtures\accepted_sample.csv"),
    FileCsv = Nguon,
    Csv = Csv.Document(FileCsv, [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    TieuDe = Table.PromoteHeaders(Csv, [PromoteAllScalars = false]),
    // Đặt kiểu tay theo DATA_CONTRACT mục 3.7. Culture "en-US" vì CSV dùng dấu chấm thập phân:
    // Windows tiếng Việt mặc định hiểu "10.50" là 1050.
    DatKieu = Table.TransformColumnTypes(TieuDe, {
        {"source_row_number", Int64.Type},
        {"transaction_date", type date}, {"fx_date", type date}, {"ingestion_date", type date},
        {"read_at", type datetimezone}, {"processed_at", type datetimezone},
        {"snapshot_cutoff", type datetimezone},
        {"amount_usd", type number}, {"fx_rate", type number}, {"amount_vnd", Int64.Type}
    }, "en-US"),
    // Các cột còn lại (event_id, merchant_name, user_id, card_id, zip, mcc, ...) giữ kiểu Text.
    // merchant_name là số 64-bit có thể âm: kiểu số sẽ mất chữ số và gộp nhầm merchant.
    KhongRoThanhPho = Table.ReplaceValue(DatKieu, "", "(Không rõ)", Replacer.ReplaceValue, {"merchant_city"}),
    // Snapshot đã loại trùng; fixture A0 cố ý có dòng trùng để thử bước này
    LoaiTrung = Table.Distinct(KhongRoThanhPho, {"event_id"}),
    Gio = Table.AddColumn(LoaiTrung, "gio", each Number.From(Text.Start([transaction_time], 2)), Int64.Type)
in
    Gio
```

Không bấm "Detect data type" và xóa bước **Changed Type** nếu Power BI tự thêm.

## 2. Bảng ngày `DimDate`

Modeling → **New Table**:

```dax
DimDate =
ADDCOLUMNS (
    CALENDAR (
        DATE ( YEAR ( MIN ( FactTransactions[transaction_date] ) ), 1, 1 ),
        DATE ( YEAR ( MAX ( FactTransactions[transaction_date] ) ), 12, 31 )
    ),
    "Nam", YEAR ( [Date] ),
    "Thang so", MONTH ( [Date] ),
    "Thang", FORMAT ( [Date], "mm/yyyy" ),
    "Nam thang", YEAR ( [Date] ) * 100 + MONTH ( [Date] ),
    "Thu", WEEKDAY ( [Date], 2 ),
    "Loai ngay", IF ( WEEKDAY ( [Date], 2 ) >= 6, "Cuối tuần", "Ngày thường" )
)
```

- Chọn bảng `DimDate` → **Mark as date table** → cột `Date`.
- Cột `Thang`: **Sort by column** → `Nam thang` (để 02/2024 đứng sau 01/2024).
- Model view: kéo `DimDate[Date]` → `FactTransactions[transaction_date]` (một-nhiều, lọc một chiều). Phân tích theo `transaction_date` (ngày giao dịch gốc), không theo `fx_date` hay `ingestion_date`.

## 3. Measure

Chọn bảng `FactTransactions` → **New Measure**, tạo lần lượt:

```dax
So giao dich = DISTINCTCOUNT ( FactTransactions[event_id] )
Tong VND = SUM ( FactTransactions[amount_vnd] )
Tong USD = SUM ( FactTransactions[amount_usd] )
Gia tri trung binh VND = DIVIDE ( [Tong VND], [So giao dich] )
So hoan tien = CALCULATE ( [So giao dich], FactTransactions[amount_usd] < 0 )
Snapshot dang xem = SELECTEDVALUE ( FactTransactions[snapshot_id], "Nhiều snapshot" )
Cutoff snapshot = MAX ( FactTransactions[snapshot_cutoff] )
```

Định dạng `Tong VND`, `Gia tri trung binh VND`: Whole number, có phân cách hàng nghìn. Tổng VND là doanh thu ròng (hoàn tiền là số âm, DATA_CONTRACT mục 6).

## 4. Trang báo cáo

| Trang | Nội dung |
| --- | --- |
| Tổng quan giao dịch | Số giao dịch thành công, doanh số VND và USD, giá trị bình quân; mã bản chụp và tín hiệu phát lại ở header. Ma trận từng đơn vị chấp nhận thẻ cho phép mở từ năm đến tháng và ngày để xem cả số giao dịch lẫn tổng VND. |
| Phân tích thời gian | Heatmap giờ × thứ, giờ cao điểm và đường tham chiếu tỷ lệ lỗi (câu 1), giao dịch lớn theo giờ (câu 6), số lượng và giá trị theo ngày thường và cuối tuần (câu 8). |
| Đơn vị chấp nhận thẻ và địa lý | Xếp hạng thành phố độc lập với KPI kênh trực tuyến (câu 2), theo doanh số và số giao dịch của từng đơn vị (câu 3), nơi có nhiều giao dịch giá trị lớn (câu 6). Phần đối chiếu dân số và vị trí nằm trong [báo cáo phân tích](../docs/analysis.md#câu-2-thành-phố-có-tổng-giá-trị-cao-nhất-liên-hệ-dân-số--vị-trí). |
| Phân tích gian lận | Thành phố hoặc đơn vị có tỷ lệ vượt ngưỡng (câu 4) và xu hướng tỷ lệ theo năm, tháng, ngày cùng số vụ theo giờ (câu 7). Các biểu đồ tỷ lệ hiển thị nhóm có ít nhất 30 sự kiện và tỷ lệ ít nhất gấp đôi mức chung trong vùng lọc. |
| Hành vi người dùng và cảnh báo | Chuỗi tối thiểu ba giao dịch có khoảng cách giữa hai giao dịch liền kề không quá 10 phút, tính trên từng người dùng và phiên (câu 5). So sánh tỷ lệ lỗi và gian lận theo người dùng, thẻ (câu 9) và các đề xuất vận hành (câu 10). |

Thanh điều hướng và bộ lọc ngày, phiên có trên mỗi trang. Các bộ lọc chỉ áp dụng cho trang đang xem. Giữ Ctrl khi bấm nút điều hướng trong chế độ chỉnh sửa của Desktop.

Doanh số chỉ lấy từ `FactTransactions`. Bảng `Events` kết hợp các giao dịch này với các file CSV trong hai nhánh audit HDFS, theo phiên và mốc chốt của bản chụp đang công bố. Nó dùng làm mẫu số tỷ lệ gian lận và tỷ lệ lỗi. Trường ngày gốc lọc cả hai bảng qua `DimDate`. Nhóm giá trị lớn bắt đầu từ phân vị 95 (exclusive) của số tiền USD dương trong các giao dịch thành công trong khoảng ngày và phiên đã chọn, với tối thiểu 20 giao dịch dương để tính phân vị.

Với nguồn `Mau`, phần doanh số dùng fixture thành công. Kết quả lỗi và gian lận chỉ có ý nghĩa với nguồn HDFS có dữ liệu audit. Dữ liệu đề bài có một người dùng nên cần đọc kết quả người dùng cùng bảng theo thẻ. Các cảnh báo trên báo cáo là kết quả phân tích, chưa phải luật chặn giao dịch đang chạy trên Spark.

### Cách đọc chỉ số và phạm vi mẫu

- Giờ cao điểm là giờ có số giao dịch thành công ít nhất gấp đôi bình quân trên 24 giờ của khoảng ngày và phiên đã chọn. Biểu đồ lỗi dùng tỷ lệ lỗi trên toàn bộ sự kiện, với ít nhất 30 sự kiện mỗi giờ. Đường tham chiếu lấy tỷ lệ lỗi toàn vùng chọn, không lấy trung bình đơn giản của các tỷ lệ từng giờ.
- Tỷ trọng gian lận trực tuyến chia cho tất cả vụ gian lận. Tỷ lệ gian lận trực tuyến chia cho tất cả sự kiện trực tuyến. Bộ lọc thành phố/kênh áp dụng cho các chỉ số trên cùng trang.
- Chuỗi tính theo người dùng và phiên trên lịch sử đã nạp. Khi lọc ngày, báo cáo đếm chuỗi có giao dịch chạm vùng lọc và giữ mốc bắt đầu, kết thúc của toàn chuỗi. Ô tỷ lệ ở bảng theo thẻ chỉ tô màu khi vượt mức chung và có ít nhất 100 sự kiện.
- Power BI đọc riêng bản chụp đang công bố. Bản lịch sử và bản dự phòng không được cộng vào KPI. Cùng một dòng CSV phát lại ở phiên khác có mã sự kiện khác; chỉ số ở header phát hiện phần lặp theo cặp `source_file_id` và `source_row_number` nếu chúng cùng nằm trong vùng lọc. Cặp này không phát hiện nội dung giống nhau giữa hai file có dấu vân tay khác nhau. Báo cáo giữ nguyên nghiệp vụ đối soát theo phiên. Khi phân tích giao dịch gốc, chọn một phiên thay vì cộng các lần phát lại.
- CSV đầy đủ có 19.963 sự kiện của đúng một người dùng, năm thẻ và không có dòng trùng nguyên văn. File demo là 24 dòng đầu, không phải mẫu ngẫu nhiên. Đề và lịch sử repo không mô tả phương pháp chọn người dùng này từ tập gốc, nên kết quả chỉ mô tả tập đã cung cấp. Tên thành phố và bang được dùng để xếp hạng; không có tọa độ điểm giao dịch được xác thực.

## 5. Kiểm tra khớp bảng tính tay (tiêu chí xong C3)

Với dữ liệu mẫu A0, so card và matrix với `bang_tinh_tay_C2.xlsx`:

| Slicer `run_id` | `So giao dich` | `Tong VND` |
|---|---:|---:|
| `run_20261202_090000_a0aa01` | 24 | 14.087.500 |
| `run_20261203_090000_a0aa02` | 24 | 16.837.500 |
| Không chọn | 48 | 30.925.000 |

Kiểm tra thêm merchant `-8039139503166257571` hiển thị đủ 19 chữ số (không thành `-8.04E+18`), và phiên 01 của merchant này là 2 GD / 650.000 VND.

## 6. Đổi nguồn sang HDFS (C4)

Cần stack Docker đang chạy, DAG `report_snapshot_daily` đã tạo `transactions.csv`, và dòng `127.0.0.1 datanode` trong file hosts (TROUBLESHOOTING.md mục 2).

Mô hình có sẵn tham số **`NguonDuLieu`** (Home → Transform data → Edit parameters):

| Giá trị | Nguồn |
|---|---|
| `HDFS` (mặc định) | `Hdfs.Files("http://localhost:9870/webhdfs/v1/credit_card/reports/published")`, lấy file `transactions.csv` |
| `Mau` | `data/fixtures/accepted_sample.csv`, dùng khi đối chiếu bảng tính C2 (mục 5) |

Lần đầu Power BI hỏi xác thực: chọn **Anonymous**. Bảng doanh số chỉ lấy `transactions.csv`. Bảng `Events` đọc thêm `manifest.json` để lấy phiên và mốc chốt, cùng CSV audit để tính lỗi và gian lận.

Sau mỗi lần DAG chạy: bấm **Refresh**, đối chiếu card `Snapshot dang xem` và `Tong VND` với:

```powershell
docker exec cc-namenode hdfs dfs -cat /credit_card/reports/published/manifest.json
```

`row_count` phải bằng `So giao dich`, `total_amount_vnd` bằng `Tong VND` (khi không chọn slicer nào).

Kết quả chạy thử 14/12/2026 (24 dòng `data/samples/transactions_sample.csv`, `run_20261214_202816_c4demo`): HDFS có 23 accepted, 1 rejected (SOURCE_ERROR), 0 fraud. Power BI đọc snapshot `20261214_203059`: 23 giao dịch, 45.199.536 VND, khớp `manifest.json`.

Kết quả với **dữ liệu đầy đủ** 15/12/2026 (19.963 dòng `data/User0_credit_card_transactions.csv`, `run_20261215_123909_c5full`, DAG trigger tay): HDFS có 19.362 accepted, 574 SOURCE_ERROR, 27 fraud. Power BI đọc snapshot `20261215_124108`: 19.362 giao dịch, 40.319.325.833 VND, khớp `manifest.json`.
> Lần chạy thử trên gọi thẳng `export.snapshot.resolve_inputs/build_snapshot/publish` với cutoff = lúc chạy, vì khi đó DAG chạy tay còn lấy cutoff = `data_interval_end` = 00:30 gần nhất và bỏ sót dữ liệu xử lý sau mốc đó. Đã sửa ở commit `bc6694c`: trigger tay nay dùng lúc trigger làm cutoff, nên chạy DAG như bình thường (DAG_FLOW.md mục 4).
