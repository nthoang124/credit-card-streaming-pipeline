# Phân chia công việc – Credit Card Streaming Pipeline

Cập nhật 01/12/2026 · Hạn nộp **16/12/2026 (thứ Tư)** · Còn 15 ngày

File này là kế hoạch chung. Chi tiết từng người nằm trong:

| Người | Vai trò | File |
|---|---|---|
| **A** | Spark Streaming, tích hợp, đối soát | [A_spark.md](A_spark.md) |
| **B** | Producer Kafka, tỷ giá | [B_producer_fx.md](B_producer_fx.md) |
| **C** | Power BI, phân tích (*) | [C_powerbi.md](C_powerbi.md) |
| **D** | HDFS, Airflow, snapshot, README | [D_hdfs_airflow.md](D_hdfs_airflow.md) |

Phân vai theo PROJECT.md mục 3 và 15. Hợp đồng dữ liệu (tên trường, đường dẫn HDFS, reason_code) lấy theo PROJECT.md và `src/common/schemas.py`. Muốn đổi hợp đồng thì phải mở PR và có người khác duyệt.

## 0. Hiện trạng

Đã xong (chạy `docker compose up -d --build` hoặc `make up` là có):

- Docker: Kafka 3.8 (KRaft), HDFS 3.3.6 (heap 512 MB mỗi daemon), Spark 3.5.10 (1 master + 1 worker), Airflow 2.10. Cấu hình trong `docker/<service>/config/`.
- Container `tools` (Python 3.10) cho producer, tỷ giá, smoke test, pytest. Mỗi máy chỉ cần Docker; lệnh xem ARCHITECTURE.md mục 4 "Lệnh chạy".
- Smoke test: `make smoke` (hoặc `docker compose run --rm tools python scripts/smoke_test.py`) kiểm tra Kafka, WebHDFS, Spark, Airflow.
- Topic `credit_card.transactions.v1` (3 partition) và cây thư mục `/credit_card/...` trên HDFS.
- Khung code: `src/common/config.py`, `src/common/schemas.py`, stub `scraper.py`, `snapshot.py`, 2 DAG.
- 24 dòng mẫu trong `data/samples/transactions_sample.csv`.

Chưa có: producer, dịch vụ tỷ giá, Spark job, snapshot, báo cáo Power BI, phân tích (*), README.

## Quyết định đã chốt

| Ngày | Quyết định | Ảnh hưởng |
|---|---|---|
| 01/12 (M0) | Producer chỉ loại dòng không đọc được (sai số cột, sai header). Mọi kiểm tra nghiệp vụ (ngày, tiền, fraud, lỗi nguồn) do Spark làm | DATA_CONTRACT mục 4; B2, B5, A3 |
| 01/12 (M0) | Hàm chuẩn hóa nằm phía producer nên A8 (unit test chuẩn hóa) chuyển cho B, thành **B8** | A_spark.md, B_producer_fx.md |
| 01/12 (M0) | Quy tắc nghiệp vụ: Amount âm = hoàn tiền (accepted); `errors` khác null = rejected `SOURCE_ERROR`; city trống vẫn accepted; cuối tuần dùng tỷ giá gần nhất | DATA_CONTRACT mục 4, 6; A3, B3, C1 |
| 01/12 | Bỏ pending_fx và task A6. Thiếu tỷ giá thì Spark dùng bản ghi `fx_date` gần nhất; chưa có bản ghi nào thì job dừng | DATA_CONTRACT mục 4, 6; A3–A5, B6; `init-hdfs.sh` |
| 01/12 (M0) | Chốt cột: `PUBLISHED_COLUMNS` = accepted + `ingestion_date`, `snapshot_id`, `snapshot_cutoff`; rejected và fraud có thêm cột nghiệp vụ (`REJECTED_COLUMNS`, `FRAUD_COLUMNS` trong `schemas.py`) | A0, A5, D3, C1, câu 4/7/9 |
| 01/12 | A tạo dữ liệu giả `data/fixtures/accepted_sample.csv` (task **A0**) để C và D không phải chờ Spark | A0; C1, C2, D2, D3 làm trên fixture từ 03/12 |
| 01/12 | Giãn lịch: D3, D4 → 09/12; C3, C4 → 10/12; **M2 → 10/12** | Mốc M2, file C và D |
| 01/12 | Tách A7: B viết script đối soát (**B9**), A kiểm tra và giải thích kết quả | A7, B9 |
| 01/12 | Dự án chạy được trên mọi máy chỉ với Docker: producer, tỷ giá, smoke test, pytest chạy trong container `tools`; `compose.yaml` ở gốc repo; `.gitattributes` giữ LF. Makefile chỉ là lối tắt | Không cần WSL, Python, `make` hay file hosts (trừ máy chạy Power BI). ARCHITECTURE.md mục 4 |
| 01/12 | Spark Standalone còn **1 worker** (1 executor, 2 core, 1 GB); heap HDFS 512 MB mỗi daemon | Giảm RAM khi chạy job từ khoảng 7 GB xuống khoảng 3,5 GB. ARCHITECTURE.md mục 3, 12 |

## 1. Mốc tích hợp

| Mốc | Ngày | Điều kiện đạt |
|---|---|---|
| **M0** Chốt hợp đồng | 02/12 (T4) | Cả 4 người đọc và đồng ý `schemas.py`. Chốt quy tắc Amount âm, Errors?, city trống (PROJECT.md mục 17) |
| **M1** Chạy riêng từng khối | 05/12 (T7) | Mỗi khối chạy được với dữ liệu mẫu, có bằng chứng (log, ảnh chụp) |
| **M2** Chạy đầu-cuối | 10/12 (T5) | Producer → Kafka → Spark → HDFS accepted → snapshot → Power BI Refresh thấy số liệu |
| **M3** Đủ tính năng | 12/12 (T7) | Tỷ giá thật, 2 snapshot liên tiếp, phân tích (*), đối soát khớp |
| **M4** Tổng duyệt | 14/12 (T2) | Một người **không** viết README chạy lại toàn bộ theo README. Báo cáo và slide xong |
| Dự phòng | 15/12 (T3) | Sửa lỗi phát hiện ở M4, không thêm tính năng mới |
| **Nộp** | 16/12 (T4) | Nộp Moodle |

Họp ghép luồng 15 phút vào tối thứ Hai, thứ Tư, thứ Sáu (thêm buổi khi gần mốc): ai xong gì, ai đang vướng, cần ai hỗ trợ.

## 2. Tổng hợp task theo ngày

Chi tiết và tiêu chí "Xong khi" xem trong file của từng người.

| Hạn | A | B | C | D |
|---|---|---|---|---|
| 02/12 | A1 Chốt hợp đồng, **A0 Fixture accepted** | B1 Kiểm tra CSV thật | | **D1 Power BI đọc WebHDFS** |
| 03/12 | A2 Đọc Kafka ra console | B2 Producer, B3 Tỷ giá API | C2 Bảng tính tay (fixture) | |
| 04/12 | | | C1 Mô hình từ fixture | |
| 05/12 | A3 Phân loại sự kiện | B4 Scraping dự phòng | | D2 Liệt kê part-file (fixture) |
| 06/12 | A4 Join tỷ giá, tính VND | | | |
| 07/12 | | B5 Retry, log lỗi | | |
| 08/12 | A5 Ghi HDFS | | | |
| 09/12 | | | | D3 Build snapshot, D4 Publish |
| 10/12 | | B6 Ca nửa đêm, nguồn lỗi; B8 Unit test chuẩn hóa | C3 Trang tổng quan, C4 Kết nối HDFS | D5 Chạy 2 DAG |
| 11/12 | | B9 Script đối soát | | |
| 12/12 | A7 Kiểm tra đối soát | B7 Phân tích câu 5, 9 | C5 Câu 1,2,3,6,8; C6 Câu 4,7 | D6 README |
| 13/12 | | | C7 Câu 10, analysis.md | |
| 14/12 | | | | D7 Kịch bản demo |

## 3. Việc chung

| ID | Việc | Người | Hạn |
|---|---|---|---|
| X1 | Mỗi người viết phần của mình trong báo cáo: kiến trúc, cách làm, bằng chứng | Cả nhóm | 12/12 |
| X2 | Slide vấn đáp (mỗi người 2–3 slide về phần mình) | Cả nhóm, C ghép | 14/12 |
| X3 | Tổng duyệt M4: D chạy theo README trên máy của B hoặc C | D + 1 người | 14/12 |
| X4 | Nộp Moodle | A | 16/12 |

## 4. Bàn giao giữa các người

```
B ──(sự kiện Kafka, tỷ giá trên HDFS)──▶ A ──(CSV accepted / fraud / rejected)──▶ D ──(transactions.csv published)──▶ C
                                          └────────────(fraud_audit, rejected cho phân tích *)─────────────────────▶ C
```

Mỗi lần bàn giao phải kèm: đường dẫn dữ liệu, `run_id` hoặc `snapshot_id`, và cách kiểm tra nhanh.

## 5. Quy ước làm việc

- Nhánh, commit, PR, người duyệt, tag mốc và cập nhật máy sau khi merge: theo [CONTRIBUTING.md](../CONTRIBUTING.md).
- Báo lỗi tích hợp kèm `run_id` / `event_id` / `snapshot_id` để tìm lại được.
- Vướng quá nửa ngày thì báo nhóm ngay, đừng ôm.
- Cập nhật trạng thái task ngay trong file của mình (cột **Trạng thái**: ⬜ chưa làm, 🟨 đang làm, ✅ xong).

## 6. Rủi ro và phương án dự phòng

| Rủi ro | Dấu hiệu | Dự phòng |
|---|---|---|
| Power BI không đọc được WebHDFS | D1 lỗi redirect sang `datanode:9864` | Kiểm tra hosts Windows và firewall. Bất đắc dĩ thì Airflow chép thêm 1 bản CSV ra thư mục chung Windows (ghi rõ trong báo cáo) |
| API Vietcombank đổi cấu trúc | B3/B4 lỗi parse | Dùng scraping. Cả hai lỗi thì Spark dùng tỷ giá ngày gần nhất; chưa có bản ghi nào thì nhập tay tỷ giá có ghi nguồn |
| Spark job trễ | A5 chưa xong ngày 08/12 | C và D vẫn làm tiếp trên fixture A0, chỉ M2 (10/12) bị ảnh hưởng. Trễ quá 10/12 thì báo nhóm để cắt phạm vi |
| Trễ mốc M3 | 12/12 chưa đủ tính năng | Bỏ B6 xuống "nêu trong báo cáo", giữ luồng chính chạy ổn |
| Máy thiếu RAM | Container bị kill | Đã chạy 1 Spark worker. Còn thiếu thì giảm `spark.driver.memory`/`spark.executor.memory` xuống 512m trong `docker/spark/config/spark-defaults.conf` |
