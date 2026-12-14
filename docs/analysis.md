# Phân tích (*) – 10 câu hỏi

Chủ trì: **C** (câu 5, 9: **B**) · Task C5, C6, C7 · Bản nháp 14/12/2026

## Nguồn dữ liệu và ngưỡng

- **Dữ liệu:** CSV nguồn `User0_credit_card_transactions.csv` (19.963 sự kiện, 1 người dùng `user=0`, 5 thẻ `card=0..4`). Dùng CSV nguồn thay vì snapshot HDFS vì CSV có đủ cả giao dịch accepted, lỗi và fraud, còn `transactions.csv` công bố cho Power BI chỉ có accepted.
- **Trạng thái** gán theo DATA_CONTRACT mục 4: fraud trước, rồi lỗi nguồn (`Errors?` khác rỗng), còn lại accepted. Số tiền âm là hoàn tiền, vẫn accepted.
- **Ngưỡng** (cố định trong [`scripts/analyze_c.py`](../scripts/analyze_c.py) và [`scripts/analyze_user_behavior.py`](../scripts/analyze_user_behavior.py)):

| Khái niệm | Ngưỡng |
|---|---|
| Tỷ lệ fraud | Số fraud / **mọi sự kiện** có nhãn hợp lệ trong cùng nhóm (không chỉ accepted) |
| "Cao bất thường" | Tỷ lệ ≥ 2 lần mức chung, nhóm có ≥ 30 sự kiện |
| Giờ vắng bất thường | Chiếm < 1% số giao dịch accepted |
| "Giá trị lớn" | Từ phân vị 95 của số tiền dương trở lên |
| "Liên tiếp" (câu 5) | Chuỗi ≥ 3 giao dịch, cách nhau ≤ 10 phút |
| "Nhiều hơn trung bình" (câu 9) | Tỷ lệ lỗi / fraud của thẻ cao hơn mức của cả tập; nhóm < 100 GD ghi chú cỡ mẫu nhỏ |

Số liệu chi tiết câu 1–4, 6–8: [`analysis_c.md`](analysis_c.md), tạo bằng:

```powershell
docker compose run --rm tools python scripts/analyze_c.py --csv data/User0_credit_card_transactions.csv --out docs/analysis_c.md
```

Hình minh họa: trang "Phân tích" trong `powerbi/credit_card_report.pbix` ([hướng dẫn](../powerbi/README.md#4-trang-báo-cáo)).

## Câu 1: Thời điểm nhiều giao dịch nhất, khung giờ bất thường

⬜ Chờ số liệu từ `analysis_c.md` mục Câu 1: 3 giờ cao điểm, các giờ vắng, giờ có tỷ lệ lỗi ≥ 2 lần mức chung. Gợi ý từ B: cả 5 chuỗi giao dịch dày nhất đều rơi vào 13:00–13:25.

## Câu 2: Thành phố có tổng giá trị cao nhất, liên hệ dân số / vị trí

⬜ Chờ số liệu: top thành phố theo tổng USD và tỷ trọng. Dân số không có trong CSV: nếu so sánh, ghi nguồn ngoài (ví dụ U.S. Census Bureau). Dữ liệu chỉ có 1 người dùng, nên giá trị theo thành phố phản ánh nơi người đó sống và đi lại nhiều hơn là quy mô dân số.

## Câu 3: Merchant có số lượng / giá trị cao nhất

⬜ Chờ số liệu: top merchant theo số giao dịch và theo tổng giá trị, kèm MCC.

## Câu 4: Thành phố / merchant có tỷ lệ fraud cao bất thường

⬜ Chờ số liệu. Mức chung: **0,14%** (27 / 19.963, theo B7). Nhóm "bất thường" phải có tỷ lệ ≥ 0,28% và ≥ 30 sự kiện.

## Câu 5: Người dùng có nhiều giao dịch liên tiếp trong thời gian ngắn (B)

Chi tiết: [analysis_b7.md](analysis_b7.md).

- `user=0` có **318 chuỗi** liên tiếp (1.017 giao dịch, **5,09%** tổng số), **53 chuỗi** có kèm lỗi nguồn (quẹt lại sau `Insufficient Balance`, `Bad PIN`), 0 chuỗi có fraud ở ngưỡng 10 phút (1 chuỗi ở 15 phút, 3 chuỗi ở 30 phút).
- Theo thẻ: `card=3` nhiều nhất (**120 chuỗi**, 372 GD); `card=0` có chuỗi dày nhất (**6 GD trong 15 phút**, 2 lỗi, 13:08–13:23 ngày 01/09/2007).

## Câu 6: Giao dịch giá trị lớn xảy ra khi nào, ở đâu

⬜ Chờ số liệu: ngưỡng P95 (USD), khung giờ và thành phố, MCC có tỷ trọng giao dịch lớn cao hơn tỷ trọng chung.

## Câu 7: Xu hướng giao dịch fraud

⬜ Chờ số liệu: fraud theo hình thức dùng thẻ (`Use Chip`), khung giờ, năm, MCC; so trung vị số tiền fraud với accepted.

## Câu 8: Ngày thường so với cuối tuần

⬜ Chờ số liệu: giao dịch / ngày, USD / ngày, USD / giao dịch, tỷ lệ lỗi và fraud của mỗi nhóm (đã chia theo số ngày lịch).

## Câu 9: Người dùng nhiều lỗi hoặc fraud hơn trung bình (B)

Chi tiết: [analysis_b7.md](analysis_b7.md). Mức chung: lỗi **2,88%** (574 / 19.963), fraud **0,14%** (27 / 19.963).

| Thẻ | Tổng GD | Tỷ lệ lỗi | Tỷ lệ fraud | Nhận xét |
|---|---:|---:|---:|---|
| `card=0` | 5.011 | 2,53% | **0,26%** | Fraud gần gấp đôi mức chung (13 / 27 vụ) |
| `card=3` | 9.391 | **3,19%** | 0,13% | Chiếm 52,3% tổng số lỗi, chủ yếu `Insufficient Balance` (271) |
| `card=1` | 1.203 | **3,24%** | 0,00% | Lỗi cao hơn mức chung |
| `card=4` | 26 | 3,85% | 0,00% | Cỡ mẫu nhỏ, chưa đủ kết luận |

## Câu 10: Đề xuất cải tiến

Mỗi đề xuất dẫn số liệu ở câu tương ứng.

| # | Đề xuất | Căn cứ |
|---|---|---|
| 1 | **Luật tốc độ giao dịch**: cảnh báo khi một thẻ có ≥ 3 giao dịch trong ≤ 10 phút kèm lỗi từ chối liên tiếp | Câu 5: 53 / 318 chuỗi liên tiếp có lỗi nguồn |
| 2 | **Xác thực bổ sung (OTP/3DS) cho thẻ có tỷ lệ fraud cao** | Câu 9: `card=0` fraud 0,26%, gần gấp đôi mức chung 0,14% |
| 3 | **Thông báo số dư / hạn mức trước khi quẹt** để giảm giao dịch bị từ chối | Câu 9: `card=3` có 271 lỗi `Insufficient Balance`, 52,3% tổng số lỗi |
| 4 | ⬜ Siết kiểm tra theo khung giờ / hình thức dùng thẻ có tỷ lệ fraud cao | Câu 7 |
| 5 | ⬜ Theo dõi riêng thành phố / merchant có tỷ lệ fraud bất thường | Câu 4 |
| 6 | ⬜ Bố trí tài nguyên xử lý (Spark, Kafka partition) theo giờ cao điểm | Câu 1, 8 |

## Giới hạn

- Dữ liệu chỉ có 1 người dùng, nên các kết luận theo thành phố, merchant phản ánh thói quen của người này, không đại diện cho toàn bộ khách hàng.
- Số fraud nhỏ (27 vụ): tỷ lệ theo nhóm dao động mạnh, nên chỉ xếp hạng nhóm có ≥ 30 sự kiện.
