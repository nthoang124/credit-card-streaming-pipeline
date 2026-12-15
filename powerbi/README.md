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

**Trang "Tổng quan" (C3)**

| Vị trí | Visual | Trường |
|---|---|---|
| Hàng trên | 4 Card | `So giao dich`, `Tong VND`, `Gia tri trung binh VND`, `Snapshot dang xem` (thêm `Cutoff snapshot` dưới dạng card nhỏ) |
| Cột trái | Slicer | `FactTransactions[run_id]`, `DimDate[Nam]`, `DimDate[Thang]`, `DimDate[Date]` (kiểu Between) |
| Giữa | Clustered bar chart "Top 10 merchant theo tổng VND" | Y: `merchant_name`, X: `Tong VND`; Filters → `merchant_name` → Top N = 10 theo `Tong VND` |
| Giữa | Column chart "Theo tháng" | X: `DimDate[Thang]`, Y: `So giao dich`, `Tong VND` (hoặc Line and column) |
| Dưới | Matrix "Thống kê merchant theo ngày, tháng, năm" (đúng yêu cầu đề) | Rows: `merchant_name`; Columns: `DimDate[Nam]` → `Thang` → `Date` (bật drill down); Values: `So giao dich`, `Tong VND` |

**Trang "Phân tích"** (hình cho câu 1, 2, 3, 6, 8; số liệu và nhận xét trong `docs/analysis.md`)

| Câu | Visual |
|---|---|
| 1 | Column chart X: `gio`, Y: `So giao dich` |
| 2 | Bar chart Y: `merchant_city`, X: `Tong VND` (Top 10). Thêm `merchant_state` vào tooltip: cùng tên thành phố có thể ở nhiều bang |
| 3 | Bar chart Top 10 `merchant_name` theo `So giao dich` |
| 6 | Scatter: X `gio`, Y `amount_usd` (Values: `event_id`), hoặc Filters `amount_usd` ≥ ngưỡng P95 trong `docs/analysis.md` |
| 8 | Clustered column X: `DimDate[Loai ngay]`, Y: `So giao dich`, `Gia tri trung binh VND` |

Câu 4, 7 cần cả giao dịch fraud và lỗi, không có trong `transactions.csv` (chỉ accepted). Số liệu hai câu này tính bằng `scripts/analyze_c.py` trên CSV nguồn, ghi trong `docs/analysis.md`.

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

Lần đầu Power BI hỏi xác thực: chọn **Anonymous**. Chỉ lấy `transactions.csv`, không lấy `transactions.prev.csv` hay `manifest.json`.

Sau mỗi lần DAG chạy: bấm **Refresh**, đối chiếu card `Snapshot dang xem` và `Tong VND` với:

```powershell
docker exec cc-namenode hdfs dfs -cat /credit_card/reports/published/manifest.json
```

`row_count` phải bằng `So giao dich`, `total_amount_vnd` bằng `Tong VND` (khi không chọn slicer nào).

Kết quả chạy thử 14/12/2026 (24 dòng `data/samples/transactions_sample.csv`, `run_20261214_202816_c4demo`): HDFS có 23 accepted, 1 rejected (SOURCE_ERROR), 0 fraud. Power BI đọc snapshot `20261214_203059`: 23 giao dịch, 45.199.536 VND, khớp `manifest.json`.

> Lần chạy thử trên gọi thẳng `export.snapshot.resolve_inputs/build_snapshot/publish` với cutoff = lúc chạy, vì khi đó DAG chạy tay còn lấy cutoff = `data_interval_end` = 00:30 gần nhất và bỏ sót dữ liệu xử lý sau mốc đó. Đã sửa ở commit `bc6694c`: trigger tay nay dùng lúc trigger làm cutoff, nên chạy DAG như bình thường (DAG_FLOW.md mục 4).
