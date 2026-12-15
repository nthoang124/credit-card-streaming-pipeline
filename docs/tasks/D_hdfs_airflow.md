# D – HDFS, Airflow, snapshot công bố

Kế hoạch chung: [TASKS.md](TASKS.md) · Nhánh git: `feat/airflow-export`

## Phạm vi

- `src/export/snapshot.py` (đã có stub 3 hàm)
- `dags/fx_rate_daily.py`, `dags/report_snapshot_daily.py` (đã có khung)
- Hạ tầng `docker/` (Kafka, Hadoop, Spark, Airflow)
- `README.md`, `docs/demo_checklist.md`

## Đầu vào / đầu ra

| | Nội dung | Từ / Cho |
|---|---|---|
| Nhận | `data/fixtures/accepted_sample.csv` (từ 03/12, để làm trước khi có dữ liệu thật) | A |
| Nhận | CSV accepted `/credit_card/processed/accepted/run_id=.../ingestion_date=.../` | A |
| Nhận | Hàm `exchange_rate.service.get_or_fetch()` | B |
| Giao | `/credit_card/reports/published/transactions.csv` + `manifest.json` | C |
| Giao | Lịch chạy, log DAG, hướng dẫn chạy (README) | Cả nhóm |

## Task

| ID | Việc | Hạn | Phụ thuộc | Xong khi | Trạng thái |
|---|---|---|---|---|---|
| D1 | Kiểm tra Power BI trên Windows đọc được WebHDFS: thêm `127.0.0.1 datanode` vào hosts của Windows, mở file thử | 02/12 | – | Power BI mở được 1 file CSV thử trên HDFS. **Làm sớm nhất, đây là rủi ro lớn nhất** | ✅ qua C4: Power BI đọc `reports/published/transactions.csv` qua WebHDFS (tham số `NguonDuLieu = HDFS`, khớp `manifest.json`) |
| D2 | `snapshot.resolve_inputs`: liệt kê part-file accepted đã commit, bỏ `_spark_metadata` và `_temporary`. Thử bằng cách chép fixture A0 lên HDFS thành vài part-file theo `run_id=`/`ingestion_date=` | 05/12 | A0 | Trả đúng danh sách file với dữ liệu thử | ✅ |
| D3 | `snapshot.build_snapshot`: gộp, loại trùng `event_id`, thêm `snapshot_id` và `snapshot_cutoff`, ghi 1 file CSV + `manifest.json` vào staging. Làm trên fixture, chạy lại với dữ liệu thật khi có A5 | 09/12 | D2, A5 | Số dòng và tổng VND khớp manifest và khớp số mong đợi của fixture | ✅ `build_snapshot`, `tests/test_snapshot.py` |
| D4 | `snapshot.publish`: chép sang `snapshots/`, đổi tên vào `published/` (giữ `transactions.prev.csv`), đọc lại để đối chiếu | 09/12 | D3 | Lỗi giữa chừng thì `published/` vẫn còn bản cũ hoàn chỉnh | ✅ `publish`, khôi phục `*.prev.*` khi lỗi |
| D5 | Bật 2 DAG, chạy tay `report_snapshot_daily`, kiểm tra lịch 00:05 và 00:30 | 10/12 | D4, B3 | 2 lần chạy liên tiếp tạo 2 snapshot_id khác nhau | ✅ [evidence_d5.md](../evidence_d5.md) |
| D6 | `README.md`: yêu cầu máy (chỉ cần Docker, ARCHITECTURE.md mục 4), lệnh `docker compose` và `make` tương ứng, file hosts cho máy Power BI, thứ tự chạy demo (PROJECT.md mục 13), xử lý lỗi thường gặp | 12/12 | – | Người khác làm theo được mà không cần hỏi | ✅ `README.md` |
| D7 | `docs/demo_checklist.md` và kịch bản demo vấn đáp (5–7 phút) | 14/12 | Tất cả | Đã tổng duyệt 1 lần | 🟨 [demo_checklist.md](../demo_checklist.md), chờ tổng duyệt |
| X1 | Viết phần HDFS, Airflow trong báo cáo | 12/12 | | | ⬜ |
| X3 | Tổng duyệt M4 trên máy của B hoặc C | 14/12 | | | ⬜ cần người chạy trên máy B hoặc C |

## Chạy và kiểm tra

```bash
make up / make down / make ps / make logs s=airflow
make init                # tạo lại topic + thư mục HDFS
make smoke               # kiểm tra Kafka, WebHDFS, Spark, Airflow (container tools)
make reset               # XÓA toàn bộ dữ liệu volume, cẩn thận
# Không có make: xem bảng lệnh docker compose tương ứng ở ARCHITECTURE.md mục 4 "Lệnh chạy"

# Chạy thử 1 task Airflow không cần scheduler
docker exec cc-airflow airflow tasks test report_snapshot_daily resolve_inputs 2026-12-08
```

- Airflow UI: http://localhost:8080 (admin / admin) · HDFS UI: http://localhost:9870
- 2 DAG đang tạm dừng khi tạo (`DAGS_ARE_PAUSED_AT_CREATION=true`), bật trên UI khi sẵn sàng.

Lỗi Docker treo, Airflow không lên, Power BI không đọc được WebHDFS: xem [TROUBLESHOOTING.md](../TROUBLESHOOTING.md). Hướng dẫn chạy từng bước đã có ở [HOW_TO_RUN.md](../HOW_TO_RUN.md); README (D6) có thể tóm tắt và link tới 2 file này.

## Lưu ý kỹ thuật

- Airflow đọc/ghi HDFS qua thư viện `hdfs` (WebHDFS, `http://namenode:9870`), đã cài trong `docker/airflow/requirements.txt`. Không cần Hadoop client.
- Thêm thư viện cho Airflow thì sửa `docker/airflow/requirements.txt` rồi `make up` (tự build lại).
- DB của Airflow (SQLite) nằm trong container. Tạo lại container (đổi image, `--force-recreate`) thì mất lịch sử chạy và 2 DAG về trạng thái tạm dừng: bật lại trên UI trước khi demo.
- Heap HDFS đặt trong `docker/hadoop/config/hadoop.env` (`HDFS_NAMENODE_OPTS`, `HDFS_DATANODE_OPTS`, đang là 512 MB).
- Part-file của Spark nằm rải theo `run_id=` và `ingestion_date=`. Snapshot phải đưa 2 giá trị này thành cột.
- Snapshot ghi **đúng 1 file** CSV, không chia part-file, UTF-8, có header.
- DAG `report_snapshot_daily` đặt `max_active_runs=1`, chỉ một lần công bố chạy tại một thời điểm.
- `ds` của lịch daily là ngày hôm trước. Cutoff nên lấy từ `data_interval_end`.
- Thứ tự chạy demo theo PROJECT.md mục 13: dừng producer trước, chờ Spark xử lý hết, rồi mới dừng Spark.
