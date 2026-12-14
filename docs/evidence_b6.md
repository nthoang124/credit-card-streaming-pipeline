# Bằng chứng kiểm thử Task B6 – Chạy qua nửa đêm & Cả hai nguồn tỷ giá lỗi

Ngày chạy kiểm thử: `2026-12-14` · Phụ trách: **B**

## 1. Ca 1 – Phiên Producer chạy qua nửa đêm tự đổi `fx_date`

- **Mục tiêu:** Khi phiên Producer đọc dòng CSV trước và sau mốc `00:00` (`Asia/Ho_Chi_Minh`), các sự kiện đọc trước `00:00` mang `fx_date="2026-12-14"`, còn các sự kiện đọc từ `00:00` trở đi tự động chuyển sang `fx_date="2026-12-15"`, trong khi ngày giao dịch gốc (`transaction_date`) vẫn giữ nguyên.
- **File kiểm thử:** [`tests/test_b6_midnight_and_fx_failure.py`](../tests/test_b6_midnight_and_fx_failure.py)
- **Lệnh chạy:**
  ```bash
  docker compose run --rm tools pytest -v -p no:cacheprovider tests/test_b6_midnight_and_fx_failure.py
  ```
- **Log kết quả:**
  ```text
  ============================= test session starts ==============================
  platform linux -- Python 3.10.22, pytest-9.2.0, pluggy-1.7.0 -- /opt/venv/bin/python
  rootdir: /app
  configfile: pyproject.toml
  collecting ... collected 2 items

  tests/test_b6_midnight_and_fx_failure.py::test_b6_producer_switches_fx_date_across_midnight PASSED [ 50%]
  tests/test_b6_midnight_and_fx_failure.py::test_b6_both_fx_sources_fail_preserves_previous_day_rate_on_hdfs PASSED [100%]

  ============================== 2 passed in 1.59s ===============================
  ```

## 2. Ca 2a – Cả API và Scraping tỷ giá đều lỗi (chạy thật trên container `tools`)

- **Mục tiêu:** Khi cả `FX_API_URL` lẫn `FX_SCRAPE_URL` đều không truy cập được ở ngày mới, dịch vụ tỷ giá báo lỗi rõ ràng (`exit code = 1`), không tạo file `rate.json` rỗng/hỏng và giữ nguyên bản ghi tỷ giá ngày cũ trên HDFS.
- **Lệnh chạy:**
  ```bash
  docker compose run --rm \
    -e FX_API_URL=http://invalid-api.local/pXML.aspx \
    -e FX_SCRAPE_URL=http://invalid-web.local/Ty-gia \
    -e FX_RETRIES=1 \
    tools python -m exchange_rate.service
  ```
- **Log thực tế:**
  ```text
  2026-12-14 10:18:29,275 INFO [hdfs.client] Instantiated <InsecureClient(url='http://namenode:9870')>.
  2026-12-14 10:18:29,275 INFO [hdfs.client] Fetching status for '/credit_card/reference/fx_rates/fx_date=2026-12-14/rate.json'.
  2026-12-14 10:18:33,467 WARNING [exchange_rate.api] Lần thử 1/1 lấy XML tỷ giá Vietcombank thất bại: HTTPConnectionPool(host='invalid-api.local', port=80): Max retries exceeded with url: /pXML.aspx ...
  2026-12-14 10:18:33,467 WARNING [exchange_rate.service] Lấy tỷ giá qua API thất bại (...), chuyển sang scraping dự phòng...
  2026-12-14 10:18:37,472 WARNING [exchange_rate.scraper] Lần thử 1/1 scraping tỷ giá Vietcombank thất bại: HTTPConnectionPool(host='invalid-web.local', port=80): Max retries exceeded with url: /Ty-gia ...
  2026-12-14 10:18:37,472 ERROR [exchange_rate.service] Lấy tỷ giá thất bại: Không lấy được tỷ giá cho 2026-12-14 từ cả API (...) và scraping (...)
  Exit code: 1
  ```

## 3. Ca 2b – Spark tự dùng tỷ giá ngày gần nhất trước đó (chạy thật trên `cc-spark-master`)

- **Mục tiêu:** Khi sự kiện đọc sau nửa đêm mang `fx_date="2026-12-15"` nhưng HDFS mới chỉ có tỷ giá `fx_date=2026-12-14/rate.json` (`25900.00`), Spark vẫn xử lý thành công (`ACCEPTED`), quy đổi `20.00 USD × 25900.00 = 518000 VND`, và ghi nhận `fx_date="2026-12-14"` (ngày của bản ghi tỷ giá đã dùng) trong đầu ra `accepted`.
- **File kiểm thử:** [`tests/test_streaming_b6_fallback_fx.py`](../tests/test_streaming_b6_fallback_fx.py)
- **Lệnh chạy:**
  ```bash
  docker compose exec -w /opt/spark-apps spark-master sh -c \
    'python3 -m pytest -v -p no:cacheprovider tests/test_streaming_b6_fallback_fx.py'
  ```
- **Log kết quả:**
  ```text
  ============================= test session starts ==============================
  platform linux -- Python 3.10.12, pytest-9.2.0, pluggy-1.7.0 -- /usr/bin/python3
  rootdir: /opt/spark-apps
  configfile: pyproject.toml
  collecting ... collected 1 item

  tests/test_streaming_b6_fallback_fx.py::test_b6_spark_uses_previous_day_rate_when_new_day_fx_missing PASSED [100%]

  ============================== 1 passed in 26.77s ==============================
  ```
