# Phân tích (*) – 10 câu hỏi

Chủ trì: **C** (câu 5, 9: **B**) · Task C5, C6, C7 · Cập nhật 15/12/2026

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

Hình trong tài liệu này vẽ bằng [`scripts/plot_c.py`](../scripts/plot_c.py) từ cùng hàm và ngưỡng. Báo cáo tương tác: `powerbi/credit_card_report.pbip` (câu 1, 2, 3, 8; câu 4 và 7 không có vì nguồn của Power BI chỉ gồm giao dịch accepted).

**Đối chiếu với pipeline:** ngày 15/12/2026 đã chạy đủ 19.963 dòng qua Kafka → Spark → HDFS (`run_20261215_123909_c5full`). Kết quả khớp tuyệt đối với CSV: 19.362 accepted, 574 lỗi nguồn, 27 fraud. Snapshot công bố `20261215_124108` có 19.362 dòng, 40.319.325.833 VND (tỷ giá 25.820 VND/USD).

## Tóm tắt

| Câu | Trả lời ngắn |
|---|---|
| 1 | Cao điểm 06h, 13h, 20h (69,7% giao dịch). Bất thường: 05h có tỷ lệ lỗi gấp đôi mức chung |
| 2 | La Verne, CA: 853.802 USD, 54,7% tổng giá trị. Không theo dân số, mà theo nơi người dùng sinh hoạt |
| 3 | Nhiều giao dịch nhất: `-727612092139916043` (1.715 GD). Giá trị cao nhất: `5817218446178736267` (125.901 USD) |
| 4 | `ONLINE` 1,14%, gấp 8,4 lần mức chung. 5 merchant vượt ngưỡng nhưng mỗi nơi chỉ 1–3 vụ |
| 5 | 318 chuỗi giao dịch liên tiếp, không chuỗi nào có fraud |
| 6 | Buổi tối 18–23h, chủ yếu ở La Verne và online |
| 7 | 27 vụ dồn vào 3 đợt ngắn, đều trong khoảng 07h–16h |
| 8 | Không khác biệt đáng kể |
| 9 | `card=0` nhiều fraud, `card=3` và `card=1` nhiều lỗi |
| 10 | Khóa thẻ sau vụ fraud đầu tiên, xác thực thêm khi mua online ở merchant lạ |

## Câu 1: Thời điểm nhiều giao dịch nhất, khung giờ bất thường

![Số giao dịch theo giờ](images/c_cau1_gio.png)

- **Cao điểm:** 06h (8.890 GD, 45,9%), 13h (3.059 GD, 15,8%), 20h (1.545 GD, 8,0%). Ba giờ này chiếm **69,7%** giao dịch accepted.
- **Giờ vắng (< 1%):** 00–04h, 08h, 15h, 18h, 22h, 23h. Riêng 00–04h chỉ có 122 giao dịch (0,63%).
- **Bất thường:** **05h có tỷ lệ lỗi 5,84%** (45 / 771), gấp đôi mức chung 2,88%; 42 trong 45 lỗi là `Insufficient Balance`. Khung 02h có tổng tiền âm (−594,52 USD) vì nhiều khoản hoàn tiền của nhóm khách sạn, hãng bay.

## Câu 2: Thành phố có tổng giá trị cao nhất, liên hệ dân số / vị trí

![10 nơi có tổng giá trị cao nhất](images/c_cau2_thanh_pho.png)

- **La Verne, CA** đứng đầu với **853.801,61 USD (54,7%)**, rồi đến Mira Loma (11,9%) và Monterey Park (11,1%). Ba nơi này chiếm 77,7% tổng giá trị; `ONLINE` chiếm 9,1%.
- **Dân số: không thấy liên hệ.** La Verne chỉ có 31.334 dân, San Diego có 1.386.932 dân (gấp 44 lần) nhưng tổng giá trị ở La Verne lại gấp khoảng 125 lần San Diego (6.848,59 USD). Monterey Park đông dân gấp đôi La Verne (61.096) nhưng giá trị chỉ bằng 1/5.
- **Vị trí: có liên hệ.** Ba nơi dẫn đầu đều thuộc vùng Los Angeles – Riverside, phù hợp với việc đây là nơi người dùng này sinh sống và mua sắm hằng ngày.

Nguồn dân số (điều tra 01/04/2020): U.S. Census Bureau QuickFacts, [La Verne và San Diego](https://census.gov/quickfacts/fact/table/lavernecitycalifornia,sandiegocitycalifornia,discoverybaycdpcalifornia/PST045224), [Monterey Park](https://census.gov/quickfacts/fact/table/nationalcitycitycalifornia,montereyparkcitycalifornia/POP010220). Mira Loma không có số liệu 2020 riêng vì đã nhập vào thành phố Jurupa Valley năm 2011.

## Câu 3: Merchant có số lượng / giá trị cao nhất

![Merchant theo số giao dịch và giá trị](images/c_cau3_merchant.png)

| Xếp hạng | Theo số giao dịch | Theo tổng giá trị |
|---|---|---|
| 1 | `-727612092139916043` (siêu thị, MCC 5411): 1.715 GD | `5817218446178736267` (nhà thuốc, MCC 5912): 125.901,30 USD |
| 2 | `4060646732831064559` (siêu thị, 5411): 1.672 GD | `-727612092139916043` (siêu thị, 5411): 123.624,23 USD |
| 3 | `5817218446178736267` (nhà thuốc, 5912): 1.584 GD | `4060646732831064559` (siêu thị, 5411): 121.929,35 USD |

- Hai bảng gần như cùng một nhóm: **chi tiêu thiết yếu** (siêu thị, nhà thuốc, trạm xăng, cửa hàng bán sỉ). 5 merchant nhiều giao dịch nhất chiếm **41,4%** số giao dịch.
- Nguồn chỉ có mã merchant, không có tên; loại hình suy từ MCC.

## Câu 4: Thành phố / merchant có tỷ lệ fraud cao bất thường

![Tỷ lệ fraud theo nơi và merchant](images/c_cau4_fraud.png)

Mức chung **0,14%** (27 / 19.963), nên ngưỡng "bất thường" là **0,27%** với nhóm có ≥ 30 sự kiện.

- **Theo nơi:** chỉ `ONLINE` vượt ngưỡng: **1,14%** (15 / 1.317), gấp **8,4 lần** mức chung. La Verne có nhiều giao dịch nhất nhưng chỉ 1 vụ (0,01%). 5 thành phố khác có fraud nhưng dưới 30 sự kiện, không xếp hạng.
- **Theo merchant:** 5 merchant vượt ngưỡng, cao nhất là `-8566951830324093739` (3 / 30 = 10,0%) và `1715299929786123066` (3 / 52 = 5,8%).
- **Cần thận trọng:** mỗi merchant chỉ có 1–3 vụ, phần lớn nằm trong cùng một đợt (câu 7), nên **chưa đủ để kết luận merchant đó rủi ro**. Đáng theo dõi nhất là `-3220758452254689706` (2 / 66 = 3,0%) vì có fraud ở cả hai đợt 2015 và 2016.

## Câu 5: Người dùng có nhiều giao dịch liên tiếp trong thời gian ngắn (B)

Chi tiết: [analysis_b7.md](analysis_b7.md).

- `user=0` có **318 chuỗi** liên tiếp (1.017 giao dịch, **5,09%** tổng số), **53 chuỗi** có kèm lỗi nguồn (quẹt lại sau `Insufficient Balance`, `Bad PIN`), 0 chuỗi có fraud ở ngưỡng 10 phút (1 chuỗi ở 15 phút, 3 chuỗi ở 30 phút).
- Khi tách riêng từng thẻ còn 257 chuỗi, 26 chuỗi có lỗi (318 chuỗi ở trên gộp mọi thẻ của người dùng). `card=3` nhiều nhất (**120 chuỗi**, 372 GD); `card=0` có chuỗi dày nhất (**6 GD trong 15 phút**, 2 lỗi, 13:08–13:23 ngày 01/09/2007).

## Câu 6: Giao dịch giá trị lớn xảy ra khi nào, ở đâu

![Tỷ lệ giao dịch lớn theo khung giờ](images/c_cau6_gia_tri_lon.png)

"Giá trị lớn" là từ **174,47 USD** (phân vị 95): 936 giao dịch, 4,83% số giao dịch accepted.

- **Thời điểm:** buổi tối. 18–20h có nhiều giao dịch lớn nhất (311, 33,2%) dù chỉ chiếm 10,2% tổng giao dịch; 21–23h có tỷ lệ cao nhất (**20,8%** giao dịch là giao dịch lớn, so với 2,5% ở 06–08h).
- **Nơi:** La Verne (288, 30,8%) và `ONLINE` (246, 26,3%). Tính theo tỷ lệ thì online nổi bật hơn: **19,4%** giao dịch online là giao dịch lớn, ở La Verne chỉ 2,7%.
- **Loại hình:** phần lớn là hóa đơn định kỳ: viễn thông (MCC 4814: 136), truyền hình cáp (4899: 97), bảo hiểm (6300: 55).

## Câu 7: Xu hướng giao dịch fraud

![Fraud theo đợt](images/c_cau7_dot_fraud.png)

| Đợt | Số vụ | Thẻ | Hình thức |
|---|---:|---|---|
| 10/10 – 20/10/2008 | 10 | `card=3` | Quẹt thẻ (Swipe), ở nhiều thành phố Nam California |
| 15/11 – 20/11/2015 | 13 | `card=0` | Toàn bộ online |
| 23/02 – 06/03/2016 | 4 | `card=3` (2), `card=2` (2) | Online 2, Swipe 1, Chip 1 |

- **Fraud xảy ra theo đợt, không rải đều.** 23 / 27 vụ nằm trong hai đợt 2008 và 2015, mỗi đợt một thẻ, kéo dài 6–11 ngày. Kiểu này giống một thẻ bị lộ rồi bị dùng liên tục.
- **Hình thức:** online chiếm 55,6% số fraud nhưng chỉ 6,6% số sự kiện.
- **Giờ:** mọi vụ đều từ 07h đến 16h, không có vụ nào ban đêm. Vì chỉ có 3 đợt nên không coi đây là quy luật theo giờ.
- **Số tiền:** trung vị fraud 81,93 USD, accepted 67,63 USD. Chỉ 8 / 27 vụ đạt mức "giá trị lớn", nên **lọc theo số tiền sẽ bỏ sót phần lớn**.
- 2 trong 27 vụ có số tiền âm (hoàn tiền của giao dịch fraud trước đó).

## Câu 8: Ngày thường so với cuối tuần

![Giao dịch theo thứ trong tuần](images/c_cau8_ngay.png)

| | Ngày thường | Cuối tuần |
|---|---:|---:|
| Giao dịch / ngày | 3,01 | 3,07 |
| USD / ngày | 243,75 | 245,95 |
| USD / giao dịch | 80,86 | 80,12 |
| Tỷ lệ lỗi | 2,95% | 2,69% |
| Tỷ lệ fraud | 0,14% | 0,12% |

**Không có khác biệt đáng kể:** số giao dịch mỗi ngày chỉ lệch 2%, giá trị lệch 1% (đã chia cho số ngày lịch của mỗi nhóm). Người dùng này chi tiêu đều cả tuần.

## Câu 9: Người dùng nhiều lỗi hoặc fraud hơn trung bình (B)

Chi tiết: [analysis_b7.md](analysis_b7.md). Mức chung: lỗi **2,88%** (574 / 19.963), fraud **0,14%** (27 / 19.963).

| Thẻ | Tổng GD | Tỷ lệ lỗi | Tỷ lệ fraud | Nhận xét |
|---|---:|---:|---:|---|
| `card=0` | 5.011 | 2,53% | **0,26%** | Fraud gần gấp đôi mức chung (13 / 27 vụ) |
| `card=3` | 9.391 | **3,19%** | 0,13% | Chiếm 52,3% tổng số lỗi, chủ yếu `Insufficient Balance` (271) |
| `card=1` | 1.203 | **3,24%** | 0,00% | Lỗi cao hơn mức chung |
| `card=4` | 26 | 3,85% | 0,00% | Cỡ mẫu nhỏ, chưa đủ kết luận |

## Câu 10: Đề xuất cải tiến

Thử các luật cảnh báo trên chính dữ liệu này, từ 2004 trở đi (chi tiết: [`analysis_c.md`](analysis_c.md), mục cuối):

| Luật | Số cảnh báo | Fraud bắt được | Độ chính xác |
|---|---:|---:|---:|
| Mọi giao dịch online | 1.252 | 15 / 27 | 1,2% |
| Giá trị lớn (≥ 174,47 USD) | 877 | 8 / 27 | 0,9% |
| Online + merchant chưa từng dùng trên thẻ | 91 | 8 / 27 | 8,8% |
| Như trên, và đã có merchant mới khác trong 24 giờ | 6 | 5 / 27 | **83,3%** |

**Giảm gian lận**

| # | Đề xuất | Căn cứ |
|---|---|---|
| 1 | **Tạm khóa thẻ ngay sau vụ fraud đầu tiên** được xác nhận, chờ chủ thẻ xác minh | Câu 7: fraud đi theo đợt trên cùng thẻ. Nếu khóa sau vụ đầu thì chặn được tối đa **23 / 27** vụ |
| 2 | **Yêu cầu OTP / 3DS khi mua online ở merchant chưa từng dùng** | Câu 4: online 1,14%, gấp 8,4 lần mức chung. Bảng trên: 91 lần trong 16 năm, tức khoảng 6 lần mỗi năm, ít làm phiền khách |
| 3 | **Giữ giao dịch để xác minh** khi thẻ có merchant mới thứ hai trong 24 giờ và giao dịch là online | Bảng trên: 6 cảnh báo, đúng 5 |
| 4 | **Không dùng riêng ngưỡng số tiền hay tốc độ giao dịch** để bắt fraud | Câu 7: 19 / 27 vụ dưới mức giá trị lớn. Câu 5: 0 / 318 chuỗi liên tiếp có fraud |

**Tối ưu vận hành**

| # | Đề xuất | Căn cứ |
|---|---|---|
| 5 | **Cảnh báo số dư trước giờ cao điểm sáng**, ưu tiên `card=3` | `Insufficient Balance` chiếm 469 / 574 lỗi (81,7%), riêng `card=3` có 271. Câu 1: 05h có tỷ lệ lỗi 5,84% |
| 6 | **Dồn tài nguyên cho 06h, 13h, 20h và chạy tác vụ nặng lúc 00–04h** | Câu 1: ba giờ cao điểm chiếm 69,7%, 00–04h chỉ 0,63%. Lịch DAG hiện tại (00:05, 00:30) đã phù hợp. Không cần lịch riêng cho cuối tuần (câu 8) |

Đề xuất 2 và 3 làm được trong Spark Structured Streaming bằng trạng thái theo `(user_id, card_id)`: danh sách merchant đã dùng và thời điểm gặp merchant mới gần nhất.

## Giới hạn

- Dữ liệu chỉ có 1 người dùng, nên các kết luận theo thành phố, merchant phản ánh thói quen của người này, không đại diện cho toàn bộ khách hàng.
- Chỉ có 27 vụ fraud trong 3 đợt. Tỷ lệ theo nhóm nhỏ dao động mạnh, nên chỉ xếp hạng nhóm có ≥ 30 sự kiện.
- Các luật ở câu 10 được chọn sau khi đã xem dữ liệu. Con số 83,3% dựa trên 6 cảnh báo, **cần kiểm lại trên người dùng khác** trước khi áp dụng.
- Đề xuất 1 giả định fraud được xác nhận ngay sau vụ đầu; thực tế có độ trễ nên số vụ chặn được sẽ thấp hơn 23.
