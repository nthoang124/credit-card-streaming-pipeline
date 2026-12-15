# Checklist và kịch bản demo vấn đáp

Thời lượng 5–7 phút. Lệnh chi tiết ở [HOW_TO_RUN.md](HOW_TO_RUN.md), lỗi thường gặp ở [TROUBLESHOOTING.md](TROUBLESHOOTING.md).

## 1. Trước buổi demo (làm từ hôm trước)

- [ ] Docker Desktop cấp ít nhất 8 GB RAM. `git pull` bản mới nhất của `main`.
- [ ] Có file `.env` (chép từ `.env.example`). `CSV_PATH` trỏ tới CSV sẽ demo.
- [ ] Máy chạy Power BI có dòng `127.0.0.1 datanode` trong file hosts, đã `ipconfig /flushdns`.
- [ ] `make up` rồi `make smoke` in `Smoke test PASSED`.
- [ ] Hai DAG `fx_rate_daily` và `report_snapshot_daily` đang bật trên Airflow (http://localhost:8080, admin / admin).
- [ ] HDFS đã có tỷ giá hôm nay (`make fx`).
- [ ] Mở sẵn các tab: Airflow, Kafka UI (8082), HDFS (9870), Spark (8081), `powerbi/credit_card_report.pbip`.
- [ ] Chọn trước một `run_id` mới theo dạng `run_YYYYMMDD_HHMMSS_<tên>`, ví dụ `run_20261216_090000_demo`. Không dùng lại `run_id` cũ.
- [ ] Có sẵn ảnh chụp hoặc kết quả của một lần chạy thành công ([evidence_d5.md](evidence_d5.md)) để dự phòng.

## 2. Kịch bản

| Phút | Người | Làm | Nói |
|---|---|---|---|
| 0:00 | D | Hiện sơ đồ trong README và `docker compose ps` | "Toàn bộ hệ thống chạy trong Docker: Kafka, Spark, HDFS, Airflow. Mỗi máy chỉ cần Docker." |
| 0:45 | B | `make fx`, mở `rate.json` trên HDFS | "Tỷ giá USD/VND mua chuyển khoản của Vietcombank. Lấy qua API trước, API lỗi thì chuyển sang scraping. Mỗi ngày lưu một bản cố định để đối soát." |
| 1:30 | A | `make stream` ở terminal 1 | "Spark đọc Kafka. Mỗi micro-batch phân loại sự kiện thành accepted, fraud hoặc rejected, rồi tính `amount_vnd` theo tỷ giá của ngày đọc." |
| 2:00 | B | `RUN_ID=run_20261216_090000_demo PRODUCER_MAX_ROWS=20 make produce` ở terminal 2, mở Kafka UI | "Producer gửi từng dòng, nghỉ ngẫu nhiên 1–5 giây. `event_id` được sinh xác định, nên retry không tạo bản trùng." |
| 3:00 | A | `hdfs dfs -ls -R /credit_card/processed/accepted/run_id=run_20261216_090000_demo` | "Kết quả được ghi theo `run_id` và `ingestion_date`. Fraud và lỗi nằm ở `audit/`." |
| 3:30 | D | Trigger `report_snapshot_daily`: ô `run_id` chỉ nhập `run_20261216_090000_demo` (không dán JSON), hoặc `docker exec cc-airflow airflow dags trigger report_snapshot_daily -c '{"run_id": "run_20261216_090000_demo"}'`. Mở Graph | "DAG có 3 bước: liệt kê file đã commit, dựng snapshot loại trùng `event_id`, rồi công bố bằng đổi tên, có bản `.prev` để khôi phục." |
| 4:15 | D | `hdfs dfs -cat .../published/manifest.json` | "Manifest ghi số dòng, tổng VND và checksum. DAG chạy lúc 00:30 hằng ngày, lúc demo thì trigger tay." |
| 4:45 | C | Power BI bấm **Refresh**, chỉ thẻ `snapshot_id` | "Power BI đọc thẳng `transactions.csv` qua WebHDFS. `snapshot_id` và tổng VND khớp manifest." |
| 5:30 | C, B | Mở [analysis.md](analysis.md), chọn 2–3 câu nổi bật | Nêu ngưỡng và kết luận chính, mỗi câu kèm số liệu. |
| 6:15 | D | Trigger DAG lần 2, Refresh | "Lần chạy thứ hai tạo `snapshot_id` mới, bản trước được giữ ở `snapshots/` và `transactions.prev.csv`." |
| 6:45 | Cả nhóm | Dừng producer, chờ Spark xử lý xong rồi dừng Spark | Kết thúc, nhận câu hỏi. |

## 3. Điểm đối soát cần nói được

- Số sự kiện producer gửi = accepted + fraud + rejected, đếm theo `event_id` duy nhất (`docker compose run --rm tools python scripts/reconcile_run.py <run_id>`).
- `row_count` trong manifest = số dòng `transactions.csv` = số giao dịch trên Power BI.
- `total_amount_vnd` trong manifest = thẻ tổng VND trên Power BI.
- Chạy lại cùng dữ liệu thì ra cùng số dòng và cùng tổng tiền, chỉ đổi `snapshot_id` ([evidence_d5.md](evidence_d5.md)).

## 4. Dự phòng

| Sự cố | Cách xử lý |
|---|---|
| API Vietcombank lỗi | Service tự chuyển sang scraping. Cả hai lỗi thì Spark dùng tỷ giá có `fx_date` gần nhất |
| Spark báo chưa có tỷ giá | Chạy `make fx` rồi khởi động lại `make stream`. Checkpoint chưa tiến nên không mất dữ liệu |
| DAG báo không có giao dịch đến cutoff | Kiểm tra `run_id` trong config trigger và kiểm tra Spark đã ghi file accepted chưa |
| Power BI báo lỗi JSON hoặc không phân giải được `datanode` | [TROUBLESHOOTING.md](TROUBLESHOOTING.md) mục 1–2 |
| Máy demo treo | Trình bày bằng [evidence_d5.md](evidence_d5.md), [evidence_a7.md](evidence_a7.md) và ảnh chụp đã chuẩn bị |

## 5. Tổng duyệt

| Ngày | Người chạy | Máy | Kết quả |
|---|---|---|---|
| | | | |

Ghi lại lần tổng duyệt M4 (một người không viết README chạy lại theo README). D7 xong khi bảng này có ít nhất một dòng.
