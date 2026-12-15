# Xử lý lỗi thường gặp

Cập nhật 15/12/2026. Các lỗi dưới đây đã gặp thực tế khi dựng và chạy dự án. Lệnh chạy từ gốc repo; lệnh `make` có lệnh `docker compose` tương ứng ở [ARCHITECTURE.md](ARCHITECTURE.md) mục 4 "Lệnh chạy".

Bước đầu tiên khi có lỗi hạ tầng: chạy `make smoke` (hoặc `docker compose run --rm tools python scripts/smoke_test.py`). Script kiểm tra Kafka, WebHDFS, Spark, Airflow và in mục nào FAIL.

## 1. Power BI

### "We found an unexpected character in the JSON input"

**Nguyên nhân:** ô Server chỉ nhập `http://localhost:9870`. Đó là trang web của NameNode (HTML), không phải API WebHDFS (JSON).

**Cách sửa:** nhập đường dẫn WebHDFS đầy đủ tới thư mục cần đọc, Authentication **Anonymous**:

```
http://localhost:9870/webhdfs/v1/credit_card/reports/published
```

Nếu Power BI đã lưu cấu hình cũ: File → Options and settings → Data source settings, xóa mục `localhost:9870` rồi kết nối lại.

### Liệt kê được file nhưng không mở được / "The remote name could not be resolved: 'datanode'"

**Nguyên nhân:** khi tải nội dung file, NameNode chuyển hướng sang `http://datanode:9864/...`. Windows chưa biết tên `datanode`.

**Cách sửa:** thêm `127.0.0.1 datanode` vào file hosts của Windows (cần quyền Administrator), xem mục 2.

### Kết nối được nhưng không có file `transactions.csv`

Thư mục `/credit_card/reports/published/` chỉ có file sau khi DAG `report_snapshot_daily` chạy thành công (task D2–D4). Trong lúc chờ, thử kết nối với file mẫu:

```bash
# Chép file mẫu lên HDFS (thư mục thử, tách khỏi published/)
docker compose run --rm tools python -c "from hdfs import InsecureClient; from common.config import settings as s; c = InsecureClient(s.webhdfs_url, user=s.hdfs_user); d = s.hdfs_path('_powerbi_test'); c.makedirs(d); c.upload(d + '/transactions_sample.csv', 'data/samples/transactions_sample.csv', overwrite=True)"
```

Server trong Power BI: `http://localhost:9870/webhdfs/v1/credit_card/_powerbi_test`. Xóa khi không cần: `docker exec cc-namenode hdfs dfs -rm -r /credit_card/_powerbi_test`.

### `merchant_name` bị sai số, gộp nhầm merchant

Power BI tự nhận cột số 64-bit thành kiểu số và mất độ chính xác. Xóa bước "Changed Type" tự động, đặt Text cho `merchant_name`, `user_id`, `card_id`, `zip`, `mcc` (chi tiết: [tasks/C_powerbi.md](tasks/C_powerbi.md)).

## 2. File hosts trên Windows

Chỉ máy chạy Power BI cần. Producer, tỷ giá, Spark, Airflow chạy trong Docker nên không cần.

| Triệu chứng | Nguyên nhân | Cách sửa |
|---|---|---|
| Sửa xong nhưng `findstr datanode C:\Windows\System32\drivers\etc\hosts` không ra gì | Notepad/terminal không chạy bằng quyền Administrator, Windows không cho lưu | Chuột phải → **Run as administrator** rồi làm lại |
| `'Add-Content' is not recognized as an internal or external command` | Gõ lệnh PowerShell trong **cmd** | Dùng lệnh cmd bên dưới, hoặc mở PowerShell |
| `Access is denied` | Cửa sổ chưa có quyền Administrator | Mở lại bằng Run as administrator |
| Phần mềm diệt virus báo chặn | Defender/antivirus bảo vệ file hosts | Cho phép thao tác này rồi làm lại |

```cmd
:: cmd (Run as administrator)
echo 127.0.0.1 datanode>> C:\Windows\System32\drivers\etc\hosts
ipconfig /flushdns
findstr datanode C:\Windows\System32\drivers\etc\hosts
```

```powershell
# PowerShell (Run as administrator)
Add-Content -Path C:\Windows\System32\drivers\etc\hosts -Value "`r`n127.0.0.1 datanode"
ipconfig /flushdns
Select-String datanode C:\Windows\System32\drivers\etc\hosts
```

Kiểm tra từ Windows (PowerShell thường): `Invoke-WebRequest -UseBasicParsing "http://localhost:9870/webhdfs/v1/credit_card?op=LISTSTATUS"` phải trả về 200.

## 3. Kafka

### Không truy cập được Kafka

Kafka đang chạy nếu `make smoke` báo OK ở mục 1–2. Các nhầm lẫn hay gặp:

| Triệu chứng | Nguyên nhân | Cách đúng |
|---|---|---|
| Mở `http://localhost:29092` hoặc `:9092` bằng trình duyệt không ra gì | Kafka không có giao diện web, không nói HTTP | Dùng **Kafka UI**: http://localhost:8082 |
| Công cụ/code chạy trên máy host không kết nối được `localhost:9092` | Cổng 9092 chỉ dùng trong mạng Docker, không mở ra máy host | Từ máy host dùng `localhost:29092` |
| Máy host dùng `kafka:9092` báo không phân giải được tên | Tên `kafka` chỉ có trong mạng Docker | Từ máy host dùng `localhost:29092`; trong Docker (Spark, `tools`) dùng `kafka:9092` |
| Topic `credit_card.transactions.v1` không có message | Producer chưa chạy (hoặc chưa viết, task B) | `make produce` |

### Kafka UI không mở được hoặc không thấy cluster

- Container chưa chạy: `docker compose up -d kafka-ui`, xem log `docker compose logs kafka-ui`.
- Kafka UI ở chế độ chỉ xem, nên không có nút tạo/xóa topic hay gửi message. Cần thì đổi `KAFKA_CLUSTERS_0_READONLY=false` trong `docker/kafka-ui/config/kafka-ui.env` rồi `docker compose up -d kafka-ui`.

### Spark dừng với lỗi `Partition ...'s offset was changed from X to 0, some data may have been missed`

**Nguyên nhân:** topic bắt đầu lại từ offset 0 nhưng checkpoint của Spark trên HDFS còn nhớ offset cũ. Trước 15/12/2026, Kafka ghi vào `/tmp` trong container thay vì volume `kafka-data`, nên mỗi lần tạo lại container là mất message. Bản sửa là `KAFKA_LOG_DIRS` trong `docker/kafka/config/kafka.env`.

**Cách sửa:** dừng job Spark, đổi tên checkpoint cũ (dữ liệu đã xử lý trên HDFS không bị ảnh hưởng), rồi chạy lại `make stream`:

```powershell
docker exec cc-namenode hdfs dfs -mv /credit_card/checkpoints/transactions_v1 /credit_card/checkpoints/transactions_v1_cu
```

Job mới chỉ đọc message gửi **sau khi** nó khởi động (`startingOffsets=latest`), nên chạy producer sau khi job đã sẵn sàng.

**Lần đầu `docker compose up` sau khi pull bản sửa này**, topic cũng bắt đầu lại từ 0, nên mỗi máy đã từng chạy Spark cần làm bước trên một lần.

## 4. Docker

### `docker ps`, `docker info` treo không trả lời; container tự biến mất

Docker daemon (Docker Desktop/WSL) bị treo. Không phải lỗi của dự án.

1. Khởi động lại Docker Desktop. Trên Windows có thể chạy `wsl --shutdown` trong PowerShell rồi mở lại Docker Desktop.
2. `make up` rồi `make smoke`.
3. Hay bị lặp lại: tăng RAM cho Docker Desktop/WSL (`.wslconfig`), tắt container của dự án khác.

### Sau khi pull vẫn thấy `cc-spark-worker-1`, `cc-spark-worker-2`

Cụm đã đổi sang 1 worker (`cc-spark-worker`). `make up` có `--remove-orphans` nên tự gỡ container cũ. Chạy `docker compose` trực tiếp thì thêm cờ: `docker compose up -d --build --remove-orphans`.

### Script `.sh` lỗi `\r: command not found` (clone trên Windows)

Git trên Windows đổi xuống dòng sang CRLF. Repo đã có `.gitattributes` ép LF. Nếu clone trước khi có file này: đẩy thay đổi của mình lên, rồi clone lại.

### Docker Desktop báo container Spark chiếm khoảng 5 GB

Đó là dung lượng **image** (`cc-spark` khoảng 1,9 GB) cộng dồn theo số container dùng chung image; trên đĩa chỉ tốn 1 lần. RAM thật xem bằng `docker stats --no-stream`: khi không có job, Spark khoảng 0,4 GB; khi chạy job khoảng 3,5 GB (ARCHITECTURE.md mục 12).

## 5. Airflow

### Smoke test báo `Airflow FAIL ConnectionError ... Connection refused`

| Trường hợp | Cách xử lý |
|---|---|
| Vừa `make up` | Airflow standalone khởi động chậm (có thể vài phút). Chờ `curl http://localhost:8080/health` trả kết quả rồi chạy lại `make smoke` |
| Đã chờ lâu, đặc biệt sau khi Docker bị treo | Webserver kẹt, không mở cổng 8080. Tạo lại container: `docker compose up -d --force-recreate airflow` |

**Lưu ý:** DB SQLite của Airflow nằm trong container. Tạo lại container thì mất lịch sử chạy và 2 DAG về trạng thái tạm dừng: bật lại trên UI (http://localhost:8080, admin/admin) hoặc `docker exec cc-airflow airflow dags unpause <dag_id>`.

### `report_snapshot_daily` lỗi "không có giao dịch nào đến cutoff"

- Kiểm tra `run_id` trong config trigger có đúng phiên producer không: `docker exec cc-namenode hdfs dfs -ls /credit_card/processed/accepted`.
- Spark có thể chưa ghi xong micro-batch: chờ vài giây sau khi producer dừng rồi trigger lại.
- Trigger tay dùng thời điểm trigger làm cutoff. Lần chạy theo lịch dùng mốc 00:30, nên chỉ lấy dữ liệu xử lý trước mốc đó.

## 6. Test

| Triệu chứng | Nguyên nhân | Cách xử lý |
|---|---|---|
| `make test`: `no tests ran`, mã thoát 5 | `tests/` chưa có file test | Bình thường cho tới khi có test |
| `make test-spark`: `no tests ran`, mã thoát 4 | Chưa có `tests/test_streaming*.py` | Bình thường cho tới khi A thêm test Spark |
| `make test` lỗi `ModuleNotFoundError: pyspark` khi thu thập test | File test Spark không đặt tên `test_streaming*.py`; container `tools` không có pyspark/Java | Đổi tên file thành `test_streaming*.py`, chạy bằng `make test-spark` |
| `make test-spark` lỗi `ModuleNotFoundError: confluent_kafka` / `hdfs` | Test Spark import code producer/tỷ giá; image Spark không có các thư viện đó | Tách test đó sang file khác, chạy bằng `make test` |
| `make test-spark` báo không kết nối được container | Cụm chưa chạy | `make up` trước |
