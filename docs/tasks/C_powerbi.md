# C – Power BI và phân tích (*)

Kế hoạch chung: [TASKS.md](TASKS.md) · Nhánh git: `feat/powerbi`

## Phạm vi

- `powerbi/credit_card_report.pbix` (tạo mới)
- `docs/analysis.md` (tạo mới): kết quả 10 câu phân tích (*)
- Bảng tính tay đối chiếu (Excel, để trong `powerbi/`)
- Ghép slide vấn đáp

## Đầu vào / đầu ra

| | Nội dung | Từ / Cho |
|---|---|---|
| Nhận | `data/fixtures/accepted_sample.csv` (từ 03/12, để làm trước khi có dữ liệu thật) | A |
| Nhận | `/credit_card/reports/published/transactions.csv` qua WebHDFS | D |
| Nhận | `/credit_card/audit/fraud/`, `/credit_card/audit/rejected/` cho câu 4, 7 | A |
| Nhận | Kết quả câu 5, 9 | B |
| Giao | Báo cáo Power BI, `docs/analysis.md`, slide | Cả nhóm |

## Task

| ID | Việc | Hạn | Phụ thuộc | Xong khi | Trạng thái |
|---|---|---|---|---|---|
| C2 | Bảng tính tay (Excel) trên `data/fixtures/accepted_sample.csv`: số giao dịch, tổng VND theo merchant / ngày / tháng / năm (sau khi loại trùng `event_id`) | 03/12 | A0 | Dùng làm chuẩn đối chiếu | ✅ `powerbi/bang_tinh_tay_C2.xlsx` |
| C1 | Dựng mô hình từ `data/fixtures/accepted_sample.csv`: FactTransactions, DimDate. Kiểu dữ liệu theo DATA_CONTRACT mục 3.7 | 04/12 | A0 | File `.pbix` mở được, `merchant_name` âm không mất số | ✅ `powerbi/credit_card_report.pbip` |
| C3 | Trang tổng quan: số giao dịch, tổng VND, top merchant, lọc theo run_id / ngày / tháng / năm, hiển thị `snapshot_id`. Làm trước trên fixture, chuyển nguồn sang HDFS ở C4 | 10/12 | C1, D4 | Khớp bảng tính tay C2 | ✅ 2 trang trong `credit_card_report.pbip`, số khớp C2 |
| C4 | Kết nối thật: Get Data → Hadoop File (HDFS) → `reports/published/transactions.csv` | 10/12 | D4, D1 | Refresh lấy được snapshot mới | ✅ tham số `NguonDuLieu = HDFS`, khớp `manifest.json` |
| C5 | Phân tích (*) câu 1, 2, 3, 6, 8: giờ cao điểm, thành phố, merchant, giao dịch lớn, ngày thường/cuối tuần | 12/12 | C4 | Mỗi câu có 1 hình và 1–2 câu nhận xét | ✅ `docs/analysis.md`, hình trong `docs/images/` |
| C6 | Phân tích (*) câu 4, 7: tỷ lệ fraud theo city/merchant, xu hướng fraud (dùng `audit/fraud` + tổng sự kiện) | 12/12 | A5 | Mẫu số là tổng sự kiện, không chỉ accepted | ✅ `docs/analysis.md`, đối chiếu đủ 19.963 sự kiện qua pipeline |
| C7 | Câu 10: đề xuất cải tiến từ kết quả trên, tổng hợp `docs/analysis.md` | 13/12 | C5, C6, B7 | Mỗi đề xuất dẫn số liệu cụ thể | ✅ 6 đề xuất trong `docs/analysis.md` |
| X1 | Viết phần Power BI và phân tích trong báo cáo | 12/12 | | | ⬜ |
| X2 | Ghép slide vấn đáp | 14/12 | | | ⬜ |

## Phân công 10 câu phân tích (*)

| Câu | Nội dung | Người |
|---|---|---|
| 1 | Khung giờ nhiều giao dịch nhất, giờ bất thường | C |
| 2 | Thành phố có tổng giá trị cao nhất | C |
| 3 | Merchant có số lượng / giá trị cao nhất | C |
| 4 | Thành phố / merchant có tỷ lệ fraud cao bất thường | C (dữ liệu từ A) |
| 5 | Người dùng có nhiều giao dịch liên tiếp trong thời gian ngắn | B |
| 6 | Giao dịch giá trị lớn xảy ra khi nào, ở đâu | C |
| 7 | Xu hướng giao dịch fraud (giờ, merchant, city) | C (dữ liệu từ A) |
| 8 | Ngày thường so với cuối tuần | C |
| 9 | Người dùng nhiều lỗi / fraud hơn trung bình | B |
| 10 | Đề xuất cải tiến | C tổng hợp |

## Kết nối Power BI với HDFS

1. Máy Windows: thêm `127.0.0.1 datanode` vào `C:\Windows\System32\drivers\etc\hosts` (D làm cùng ở task D1). Cần quyền Administrator:
   - cmd (Run as administrator): `echo 127.0.0.1 datanode>> C:\Windows\System32\drivers\etc\hosts`
   - PowerShell (Run as administrator): `Add-Content -Path C:\Windows\System32\drivers\etc\hosts -Value "`r`n127.0.0.1 datanode"`
   - Sau đó `ipconfig /flushdns`.
2. Get Data → **Hadoop File (HDFS)** → Server: **`http://localhost:9870/webhdfs/v1/credit_card/reports/published`** → Authentication: **Anonymous**.
   - Phải có `/webhdfs/v1/...`. Chỉ nhập `http://localhost:9870` thì Power BI nhận trang HTML của NameNode và báo lỗi *"We found an unexpected character in the JSON input"*.
   - Đã kiểm tra ngày 01/12/2026 với file thử `/credit_card/_powerbi_test/transactions_sample.csv` (Server `http://localhost:9870/webhdfs/v1/credit_card/_powerbi_test`).
3. Bấm **Transform Data**, ở dòng `transactions.csv` bấm **Binary** để mở nội dung, không gộp cả thư mục (Combine).
4. Tắt tự nhận kiểu, đặt kiểu tay:
   - Text: `merchant_name`, `user_id`, `card_id`, `zip`, `mcc`, `event_id`, `run_id`
   - Decimal: `amount_usd`, `fx_rate`, `amount_vnd`
   - Date: `transaction_date`, `fx_date`
5. Cập nhật: sau khi DAG `report_snapshot_daily` chạy xong, bấm **Refresh**, đối chiếu `snapshot_id` với `manifest.json`.

Gặp lỗi khi kết nối (lỗi JSON, không mở được file, sửa hosts không lưu được): xem [TROUBLESHOOTING.md](../TROUBLESHOOTING.md) mục 1–2.

## Lưu ý

- `merchant_name` là số 64-bit, có thể âm. Để kiểu số sẽ mất độ chính xác và gộp nhầm merchant.
- Phân tích theo `transaction_date` (ngày giao dịch gốc), không theo `fx_date` hay `ingestion_date`.
- Tỷ lệ fraud = số fraud / tổng sự kiện có nhãn hợp lệ. Mẫu số không chỉ gồm accepted.
- Ghi rõ ngưỡng "giá trị lớn", "liên tiếp", "bất thường" trong báo cáo.
- Câu 2 (liên hệ dân số) cần nguồn dân số bên ngoài, ghi rõ nguồn.
