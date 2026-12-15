# Phân tích (*) câu 1, 2, 3, 4, 6, 7, 8 (Task C5, C6)

- **Nguồn:** `User0_credit_card_transactions.csv`: 19,963 sự kiện đọc được, bỏ qua 0 dòng sai định dạng.
- **Trạng thái:** accepted 19,362 · lỗi nguồn 574 · fraud 27 (tỷ lệ fraud chung 0.14%).
- **Số tiền:** USD trong CSV nguồn. VND = USD × tỷ giá ngày đọc, cùng một hệ số cho mọi giao dịch của một phiên, nên thứ hạng và tỷ trọng không đổi khi quy sang VND.
- **Phạm vi:** câu 1, 2, 3, 6, 8 dùng giao dịch accepted (giống báo cáo Power BI); câu 4, 7 dùng mọi sự kiện có nhãn fraud hợp lệ làm mẫu số.
- **Ngưỡng:** "bất thường" = tỷ lệ ≥ 2 lần mức chung và nhóm có ≥ 30 sự kiện; giờ vắng = chiếm < 1% giao dịch; "giá trị lớn" = từ phân vị 95 của số tiền dương trở lên.

## Câu 1: Khung giờ nhiều giao dịch nhất, giờ bất thường

| Giờ | Số GD accepted | Tỷ trọng | Tổng USD | Tỷ lệ lỗi (mọi sự kiện) | Ghi chú |
|---|---|---|---|---|---|
| 00h | 52 | 0.27% | 570.36 | 3.70% | vắng |
| 01h | 9 | 0.05% | 1,265.10 | 0.00% | vắng |
| 02h | 18 | 0.09% | -594.52 | 5.26% | vắng |
| 03h | 24 | 0.12% | 182.41 | 4.00% | vắng |
| 04h | 19 | 0.10% | 789.23 | 0.00% | vắng |
| 05h | 726 | 3.75% | 85,188.28 | 5.84% | lỗi cao |
| 06h | 8890 | 45.91% | 834,813.65 | 3.94% |  |
| 07h | 557 | 2.88% | 43,935.78 | 2.09% |  |
| 08h | 186 | 0.96% | 13,209.51 | 0.00% | vắng |
| 09h | 945 | 4.88% | 81,028.52 | 2.06% |  |
| 10h | 390 | 2.01% | 24,904.37 | 0.00% |  |
| 11h | 382 | 1.97% | 16,128.37 | 0.26% |  |
| 12h | 382 | 1.97% | 20,246.40 | 1.54% |  |
| 13h | 3059 | 15.80% | 110,519.33 | 1.39% |  |
| 14h | 375 | 1.94% | 20,754.76 | 0.53% |  |
| 15h | 67 | 0.35% | 14,916.76 | 0.00% | vắng |
| 16h | 593 | 3.06% | 40,922.74 | 3.88% |  |
| 17h | 263 | 1.36% | 9,882.41 | 1.50% |  |
| 18h | 71 | 0.37% | 5,912.41 | 1.39% | vắng |
| 19h | 356 | 1.84% | 46,289.90 | 1.93% |  |
| 20h | 1545 | 7.98% | 150,958.93 | 1.97% |  |
| 21h | 284 | 1.47% | 20,614.76 | 1.73% |  |
| 22h | 118 | 0.61% | 14,248.10 | 2.48% | vắng |
| 23h | 51 | 0.26% | 4,866.50 | 1.92% | vắng |

Cao điểm: 06h (8,890 GD), 13h (3,059 GD), 20h (1,545 GD).

## Câu 2: Thành phố có tổng giá trị cao nhất

| Thành phố | Số GD | Tổng USD | Tỷ trọng giá trị |
|---|---|---|---|
| `La Verne, CA` | 10544 | 853,801.61 | 54.68% |
| `Mira Loma, CA` | 2330 | 185,588.87 | 11.88% |
| `Monterey Park, CA` | 2804 | 173,402.40 | 11.10% |
| `ONLINE` | 1267 | 142,239.79 | 9.11% |
| `Walnut, CA` | 14 | 12,839.12 | 0.82% |
| `Ontario, CA` | 100 | 10,260.27 | 0.66% |
| `Lakeside, CA` | 10 | 8,548.75 | 0.55% |
| `San Diego, CA` | 21 | 6,848.59 | 0.44% |
| `Cancun, Mexico` | 106 | 6,736.97 | 0.43% |
| `Garden Grove, CA` | 8 | 6,540.79 | 0.42% |

Có 293 thành phố (kể cả `ONLINE`). Dân số/vị trí không có trong CSV, cần nguồn ngoài (ghi rõ nguồn khi so sánh).

## Câu 3: Merchant có số lượng / giá trị cao nhất

**Theo số giao dịch**

| Merchant | MCC · nơi đầu tiên | Số GD | Tổng USD |
|---|---|---|---|
| `-727612092139916043` | 5411 · Monterey Park, CA | 1715 | 123,624.23 |
| `4060646732831064559` | 5411 · La Verne, CA | 1672 | 121,929.35 |
| `5817218446178736267` | 5912 · La Verne, CA | 1584 | 125,901.30 |
| `2027553650310142703` | 5541 · Mira Loma, CA | 1547 | 107,314.02 |
| `-34551508091458520` | 5912 · La Verne, CA | 1493 | 118,489.78 |
| `1913477460590765860` | 5300 · La Verne, CA | 942 | 110,465.49 |
| `-5475680618560174533` | 5942 · Monterey Park, CA | 863 | 34,260.74 |
| `3527213246127876953` | 5300 · La Verne, CA | 858 | 99,798.19 |
| `-1288082279022882052` | 5499 · La Verne, CA | 677 | 13,389.41 |
| `-245178307025547046` | 5311 · La Verne, CA | 632 | 73,921.24 |

**Theo tổng giá trị**

| Merchant | MCC · nơi đầu tiên | Số GD | Tổng USD |
|---|---|---|---|
| `5817218446178736267` | 5912 · La Verne, CA | 1584 | 125,901.30 |
| `-727612092139916043` | 5411 · Monterey Park, CA | 1715 | 123,624.23 |
| `4060646732831064559` | 5411 · La Verne, CA | 1672 | 121,929.35 |
| `-34551508091458520` | 5912 · La Verne, CA | 1493 | 118,489.78 |
| `1913477460590765860` | 5300 · La Verne, CA | 942 | 110,465.49 |
| `2027553650310142703` | 5541 · Mira Loma, CA | 1547 | 107,314.02 |
| `3527213246127876953` | 5300 · La Verne, CA | 858 | 99,798.19 |
| `-245178307025547046` | 5311 · La Verne, CA | 632 | 73,921.24 |
| `7945328079774550558` | 4900 · La Verne, CA | 297 | 37,652.43 |
| `-5475680618560174533` | 5942 · Monterey Park, CA | 863 | 34,260.74 |

## Câu 4: Thành phố / merchant có tỷ lệ fraud cao bất thường

Tỷ lệ fraud chung: 0.14% (27/19,963).

**Theo thành phố**

| Thành phố | Tổng sự kiện | Số fraud | Tỷ lệ fraud | Bất thường? |
|---|---|---|---|---|
| `ONLINE` | 1317 | 15 | 1.14% | Có |
| `La Verne, CA` | 10874 | 1 | 0.01% | Không |

_5 nhóm có fraud nhưng dưới 30 sự kiện, không xếp hạng._

**Theo merchant**

| Merchant | Tổng sự kiện | Số fraud | Tỷ lệ fraud | Bất thường? |
|---|---|---|---|---|
| `-8566951830324093739` | 30 | 3 | 10.00% | Có |
| `1715299929786123066` | 52 | 3 | 5.77% | Có |
| `-3220758452254689706` | 66 | 2 | 3.03% | Có |
| `97032797689821735` | 58 | 1 | 1.72% | Có |
| `3189517333335617109` | 91 | 1 | 1.10% | Có |
| `1913477460590765860` | 986 | 2 | 0.20% | Không |
| `-245178307025547046` | 681 | 1 | 0.15% | Không |

_14 nhóm có fraud nhưng dưới 30 sự kiện, không xếp hạng._

## Câu 6: Giao dịch giá trị lớn xảy ra khi nào, ở đâu

Ngưỡng phân vị 95: **≥ 174.47 USD** → 936 giao dịch (4.83% số GD accepted).

| Khung giờ | GD lớn | Tỷ trọng trong GD lớn | Tỷ trọng trong mọi GD | % GD của khung giờ là GD lớn |
|---|---|---|---|---|
| 00–02h | 8 | 0.85% | 0.41% | 10.13% |
| 03–05h | 30 | 3.21% | 3.97% | 3.90% |
| 06–08h | 245 | 26.18% | 49.75% | 2.54% |
| 09–11h | 91 | 9.72% | 8.87% | 5.30% |
| 12–14h | 97 | 10.36% | 19.71% | 2.54% |
| 15–17h | 60 | 6.41% | 4.77% | 6.50% |
| 18–20h | 311 | 33.23% | 10.18% | 15.77% |
| 21–23h | 94 | 10.04% | 2.34% | 20.75% |

| Thành phố | GD lớn | Tỷ trọng | % GD của nhóm là GD lớn |
|---|---|---|---|
| `La Verne, CA` | 288 | 30.77% | 2.73% |
| `ONLINE` | 246 | 26.28% | 19.42% |
| `Mira Loma, CA` | 130 | 13.89% | 5.58% |
| `Monterey Park, CA` | 22 | 2.35% | 0.78% |
| `Walnut, CA` | 14 | 1.50% | 100.00% |

| MCC | GD lớn | Tỷ trọng | % GD của nhóm là GD lớn |
|---|---|---|---|
| `4814` | 136 | 14.53% | 26.82% |
| `4899` | 97 | 10.36% | 80.17% |
| `5300` | 80 | 8.55% | 4.33% |
| `6300` | 55 | 5.88% | 100.00% |
| `5912` | 54 | 5.77% | 1.66% |

## Câu 7: Xu hướng giao dịch fraud

**Theo đợt** (hai vụ cách nhau > 30 ngày là hai đợt)

| Đợt | Số fraud | Theo thẻ | Theo hình thức |
|---|---|---|---|
| 10/10/2008 – 20/10/2008 | 10 | card=3: 10 | Swipe: 10 |
| 15/11/2015 – 20/11/2015 | 13 | card=0: 13 | Online: 13 |
| 23/02/2016 – 06/03/2016 | 4 | card=3: 2, card=2: 2 | Online: 2, Swipe: 1, Chip: 1 |

Nếu khóa thẻ ngay sau vụ đầu tiên của mỗi thẻ trong mỗi đợt, chặn được tối đa 23/27 vụ.

**Theo hình thức dùng thẻ**

| Hình thức dùng thẻ | Số fraud | Tỷ trọng trong fraud | Tỷ trọng trong mọi sự kiện | Tỷ lệ fraud của nhóm |
|---|---|---|---|---|
| `Online Transaction` | 15 | 55.56% | 6.59% | 1.14% |
| `Swipe Transaction` | 11 | 40.74% | 79.35% | 0.07% |
| `Chip Transaction` | 1 | 3.70% | 14.07% | 0.04% |

**Theo khung giờ**

| Khung giờ | Số fraud | Tỷ trọng trong fraud | Tỷ trọng trong mọi sự kiện | Tỷ lệ fraud của nhóm |
|---|---|---|---|---|
| `09–11h` | 10 | 37.04% | 8.76% | 0.57% |
| `06–08h` | 6 | 22.22% | 50.17% | 0.06% |
| `12–14h` | 6 | 22.22% | 19.40% | 0.15% |
| `15–17h` | 5 | 18.52% | 4.79% | 0.52% |

**Theo năm**

| Năm | Số fraud | Tỷ trọng trong fraud | Tỷ trọng trong mọi sự kiện | Tỷ lệ fraud của nhóm |
|---|---|---|---|---|
| `2015` | 13 | 48.15% | 5.92% | 1.10% |
| `2008` | 10 | 37.04% | 5.83% | 0.86% |
| `2016` | 4 | 14.81% | 5.61% | 0.36% |

**Theo mcc**

| MCC | Số fraud | Tỷ trọng trong fraud | Tỷ trọng trong mọi sự kiện | Tỷ lệ fraud của nhóm |
|---|---|---|---|---|
| `5311` | 5 | 18.52% | 5.89% | 0.43% |
| `5300` | 4 | 14.81% | 9.69% | 0.21% |
| `3640` | 3 | 11.11% | 0.15% | 10.00% |
| `3722` | 3 | 11.11% | 0.26% | 5.77% |
| `5310` | 2 | 7.41% | 1.16% | 0.87% |
| `3001` | 1 | 3.70% | 0.05% | 11.11% |
| `3007` | 1 | 3.70% | 0.01% | 50.00% |
| `4121` | 1 | 3.70% | 0.04% | 14.29% |
| `4411` | 1 | 3.70% | 0.01% | 100.00% |
| `5411` | 1 | 3.70% | 18.77% | 0.03% |

Trung vị số tiền: fraud 81.93 USD, accepted 67.63 USD.

## Câu 8: Ngày thường so với cuối tuần

Khoảng ngày: 01/09/2002 – 28/02/2020.

| Nhóm | Số ngày lịch | Số GD | GD / ngày | USD / ngày | USD / GD | Tỷ lệ lỗi | Tỷ lệ fraud |
|---|---|---|---|---|---|---|---|
| Ngày thường | 4565 | 13760 | 3.01 | 243.75 | 80.86 | 2.95% | 0.14% |
| Cuối tuần | 1825 | 5602 | 3.07 | 245.95 | 80.12 | 2.69% | 0.12% |

## Thử luật cảnh báo fraud (căn cứ câu 10)

Bỏ 2 năm đầu vì chưa đủ lịch sử merchant. Luật chọn sau khi đã xem dữ liệu và chỉ có 27 vụ fraud, nên cần kiểm lại trên dữ liệu khác trước khi dùng.

| Luật | Số cảnh báo | Fraud bắt được | Độ chính xác |
|---|---|---|---|
| Giao dịch online | 1252 | 15/27 | 1.20% |
| Merchant mới với thẻ | 884 | 13/27 | 1.47% |
| Giá trị lớn (câu 6) | 877 | 8/27 | 0.91% |
| Online + merchant mới | 91 | 8/27 | 8.79% |
| Online + merchant mới + đã có merchant mới khác trong 24 giờ | 6 | 5/27 | 83.33% |
