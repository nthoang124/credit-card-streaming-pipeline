# Phân tích nâng cao (*) – Câu 5 và Câu 9 (Task B7)

- **Nguồn dữ liệu:** `data/User0_credit_card_transactions.csv` (19,963 giao dịch; mẫu số hợp lệ tính tỷ lệ fraud: `19,963`).
- **Ngưỡng câu 5 (giao dịch liên tiếp):** chuỗi có từ **`3` giao dịch trở lên**, khoảng cách giữa 2 giao dịch liền kề **`<= 10` phút** (theo `transaction_date` + `transaction_time` gốc).
- **Ngưỡng câu 9 (vượt trung bình):** so với mức trung bình toàn tập **tỷ lệ lỗi = `2.88%`** (`574/19,963`) và **tỷ lệ fraud = `0.14%`** (`27/19,963`); nhóm có `< 100` giao dịch được gắn lưu ý cỡ mẫu nhỏ.

## Câu 5: Người dùng có nhiều giao dịch liên tiếp trong thời gian ngắn

### Theo cấp `user_id`

| Thực thể | Tổng GD | Số chuỗi liên tiếp | Tổng GD trong chuỗi | Chuỗi dài nhất | Chuỗi có lỗi | Chuỗi có fraud |
|---|---:|---:|---:|---:|---:|---:|
| `user=0` | 19,963 | 318 | 1,017 | 6 | 53 | 0 |

### Phân rã chi tiết theo thẻ `(user_id, card_id)`

| Thực thể | Tổng GD | Số chuỗi liên tiếp | Tổng GD trong chuỗi | Chuỗi dài nhất | Chuỗi có lỗi | Chuỗi có fraud |
|---|---:|---:|---:|---:|---:|---:|
| `user=0,card=3` | 9,391 | 120 | 372 | 5 | 13 | 0 |
| `user=0,card=0` | 5,011 | 61 | 192 | 6 | 9 | 0 |
| `user=0,card=2` | 4,332 | 61 | 188 | 5 | 1 | 0 |
| `user=0,card=1` | 1,203 | 15 | 47 | 4 | 3 | 0 |
| `user=0,card=4` | 26 | 0 | 0 | 0 | 0 | 0 |

### Top 5 chuỗi giao dịch liên tiếp dày đặc nhất (theo từng thẻ)

| Thẻ | Số GD | Bắt đầu | Kết thúc | Thời lượng (phút) | Tổng USD | Số lỗi | Số fraud |
|---|---:|---|---|---:|---:|---:|---:|
| `user=0,card=0` | 6 | `2007-09-01T13:08:00` | `2007-09-01T13:23:00` | 15.0 | 133.50 | 2 | 0 |
| `user=0,card=0` | 5 | `2013-05-27T13:03:00` | `2013-05-27T13:12:00` | 9.0 | 85.84 | 1 | 0 |
| `user=0,card=3` | 5 | `2018-03-31T13:01:00` | `2018-03-31T13:12:00` | 11.0 | 358.36 | 1 | 0 |
| `user=0,card=2` | 5 | `2009-04-04T13:06:00` | `2009-04-04T13:24:00` | 18.0 | 41.64 | 0 | 0 |
| `user=0,card=0` | 4 | `2005-05-13T13:20:00` | `2005-05-13T13:25:00` | 5.0 | 0.80 | 1 | 0 |

## Câu 9: Người dùng / thẻ có tỷ lệ lỗi hoặc fraud cao hơn mức trung bình

### Theo cấp `user_id`

| Thực thể | Tổng GD | Số lỗi | Tỷ lệ lỗi (%) | Số fraud | Tỷ lệ fraud (%) | Ghi chú |
|---|---:|---:|---:|---:|---:|---|
| `user=0` | 19,963 | 574 | 2.88% | 27 | 0.14% | Tập duy nhất 1 user |

### Phân rã chi tiết theo thẻ `(user_id, card_id)`

| Thực thể | Tổng GD | Số lỗi | Tỷ lệ lỗi (%) | Vượt TB lỗi? | Số fraud | Tỷ lệ fraud (%) | Vượt TB fraud? | Lỗi phổ biến |
|---|---:|---:|---:|---|---:|---:|---|---|
| `user=0,card=0` | 5,011 | 127 | 2.53% | Không | 13 | 0.26% | Có | `{'Insufficient Balance': 90, 'Bad PIN': 18, 'Technical Glitch': 12}` |
| `user=0,card=3` | 9,391 | 300 | 3.19% | Có | 12 | 0.13% | Không | `{'Insufficient Balance': 271, 'Technical Glitch': 22, 'Bad Expiration': 4}` |
| `user=0,card=2` | 4,332 | 107 | 2.47% | Không | 2 | 0.05% | Không | `{'Insufficient Balance': 82, 'Bad PIN': 14, 'Technical Glitch': 8}` |
| `user=0,card=4` | 26 | 1 | 3.85% | Có (cỡ mẫu nhỏ) | 0 | 0.00% | Không | `{'Technical Glitch': 1}` |
| `user=0,card=1` | 1,203 | 39 | 3.24% | Có | 0 | 0.00% | Không | `{'Insufficient Balance': 26, 'Bad PIN': 10, 'Technical Glitch': 3}` |

## Nhận xét & Kết luận bàn giao cho C

1. **Về phạm vi dữ liệu:** Tập dữ liệu `User0_credit_card_transactions.csv` chỉ chứa **1 người dùng duy nhất (`user=0`, `19.963` giao dịch)** sử dụng **5 thẻ (`card=0..4`)**. Vì vậy, ngoài báo cáo tổng ở cấp `user_id`, phân tích đi sâu so sánh giữa **5 thẻ `(user_id, card_id)`** để tìm điểm bất thường có ý nghĩa thực tế (script [analyze_user_behavior.py](../scripts/analyze_user_behavior.py) vẫn hỗ trợ đầy đủ tập nhiều user khi chạy trên dữ liệu mở rộng hoặc trên HDFS theo `--run-id`).
2. **Kết luận Câu 5 (Giao dịch liên tiếp trong thời gian ngắn):**
   - Với ngưỡng **chuỗi `>= 3` giao dịch liên tiếp, khoảng cách liền kề `<= 10` phút**, `user=0` phát sinh **`318` chuỗi** (`1.017` giao dịch, chiếm `5,09%` tổng giao dịch), trong đó **`53` chuỗi** có kèm lỗi nguồn (như quẹt lại nhiều lần khi gặp `Insufficient Balance` hoặc `Bad PIN`) và `0` chuỗi chứa fraud ở ngưỡng `<= 10` phút *(mở rộng lên `<= 15` phút xuất hiện `1` chuỗi có fraud, `<= 30` phút có `3` chuỗi)*.
   - Xét theo từng thẻ: **`card=3`** có số chuỗi liên tiếp cao nhất (**`120` chuỗi**, `372` GD), kế đến **`card=0`** (**`61` chuỗi**, nhưng giữ kỷ lục chuỗi dày nhất với **`6` giao dịch trong `15` phút** kèm `2` lỗi vào khung `13:08–13:23`) và **`card=2`** (`61` chuỗi). Đáng chú ý là cả **Top 5 chuỗi dày đặc nhất** đều rơi vào khung giờ trưa **`13:00–13:25`**.
3. **Kết luận Câu 9 (Tỷ lệ lỗi và tỷ lệ fraud cao hơn trung bình):**
   - Toàn tập `user=0` có tỷ lệ lỗi **`2,88%`** (`574/19.963`) và tỷ lệ fraud **`0,14%`** (`27/19.963`, tính trên mẫu số toàn bộ sự kiện có nhãn fraud hợp lệ, không chỉ gồm `accepted`).
   - **Vượt trung bình về Fraud:** **`card=0`** nổi bật nhất với **`13` giao dịch fraud (`0,26%`) — gần gấp đôi mức trung bình (`0,14%`)**, cần ưu tiên siết quy tắc xác thực (OTP/3DS) cho thẻ này.
   - **Vượt trung bình về Lỗi:** **`card=1` (`3,24%`)** và **`card=3` (`3,19%`, chiếm `300/574 = 52,3%` tổng số lỗi, chủ yếu là `Insufficient Balance`: `271` lần)** đều vượt mức trung bình `2,88%`. Riêng `card=4` có tỷ lệ lỗi `3,85%` nhưng cỡ mẫu quá nhỏ (`n = 26`, chỉ `1` lỗi `Technical Glitch`) nên chưa đủ kết luận thống kê.
   - **Gợi ý cho Câu 10 (C tổng hợp):** Áp dụng cảnh báo tốc độ giao dịch (velocity rule: `>= 3` giao dịch trong `<= 10` phút kèm lỗi từ chối liên tiếp), tự động thông báo hạn mức/số dư cho `card=3` để giảm lỗi `Insufficient Balance`, và bật xác thực bổ sung với `card=0`.

