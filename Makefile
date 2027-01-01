.DEFAULT_GOAL := help

# Makefile chỉ là lối tắt: mỗi target gọi đúng một lệnh docker compose.
# Máy không có make (Windows PowerShell) chạy thẳng lệnh tương ứng, xem docs/ARCHITECTURE.md mục "Lệnh chạy".
# Cần Docker Compose v2.20+ (compose.yaml ở gốc repo dùng include).
DC := docker compose

# Python (producer, tỷ giá, smoke, test) chạy trong container tools, đọc .env ở gốc repo.
# Ghi đè từng lần chạy: PRODUCER_MAX_ROWS=10 make produce
# Chỉ chuyển vào container những biến có giá trị: biến rỗng sẽ che mất giá trị trong .env
# (python-dotenv không ghi đè biến đã tồn tại).
PASS_VARS := RUN_ID CSV_PATH PRODUCER_MAX_ROWS PRODUCER_MIN_DELAY_S PRODUCER_MAX_DELAY_S ZALO_BOT_TOKEN ZALO_CHAT_ID ALERT_WEBHOOK_URL
TOOLS := $(DC) run --rm --build $(foreach v,$(PASS_VARS),$(if $($(v)),-e $(v)=$($(v)))) tools

# Spark chạy trong cụm Docker; cấu hình ở docker/spark/config/spark-defaults.conf.
# Code src/ được mount tại /opt/spark-apps/src trên mọi node.
# Ghi đè chu kỳ micro-batch hoặc bật cảnh báo Zalo Bot khi demo:
#   SPARK_TRIGGER_INTERVAL="0 seconds" ZALO_BOT_TOKEN="..." ZALO_CHAT_ID="..." make stream
SPARK_PASS_VARS := SPARK_TRIGGER_INTERVAL ZALO_BOT_TOKEN ZALO_CHAT_ID ALERT_WEBHOOK_URL
SPARK_SUBMIT := $(DC) exec $(foreach v,$(SPARK_PASS_VARS),$(if $($(v)),-e $(v)="$($(v))")) spark-master /opt/spark/bin/spark-submit
APPS := /opt/spark-apps/src

help: ## Liệt kê các lệnh
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

# ---------- Hạ tầng ----------
up: ## Khởi động Kafka, HDFS, Spark, Airflow và chạy init (topic, thư mục HDFS)
	$(DC) up -d --build --remove-orphans
	$(DC) ps

down: ## Dừng container, giữ dữ liệu
	$(DC) down

reset: ## Dừng và XÓA toàn bộ volume (Kafka, HDFS, Airflow)
	$(DC) down -v

ps: ## Trạng thái container
	$(DC) ps

logs: ## Xem log, ví dụ: make logs s=namenode
	$(DC) logs -f --tail=100 $(s)

init: ## Chạy lại init topic + thư mục HDFS
	$(DC) up kafka-init hdfs-init

smoke: ## Kiểm tra Kafka, WebHDFS, Spark, Airflow
	$(TOOLS) python scripts/smoke_test.py

# ---------- Python ----------
venv: ## (Tùy chọn) .venv trên máy host cho IDE, cần uv
	uv sync --group streaming

test: ## Chạy pytest trong container tools (tự bỏ qua tests/test_streaming*.py)
	$(TOOLS) pytest -q -p no:cacheprovider

test-spark: ## Chạy tests/test_streaming*.py trong spark-master (cần make up trước)
	$(DC) exec -w /opt/spark-apps spark-master sh -c 'python3 -m pytest -q -p no:cacheprovider tests/test_streaming*.py'

lint: ## Ruff trong container tools
	$(TOOLS) ruff check --no-cache src dags tests scripts

# ---------- Pipeline ----------
produce: ## Chạy producer (đọc CSV_PATH, gửi vào Kafka)
	$(TOOLS) python -m producer.main

fx: ## Lấy tỷ giá hôm nay và ghi lên HDFS
	$(TOOLS) python -m exchange_rate.service

fixture-hdfs: ## Chép fixture A0 lên HDFS thành part-file accepted (thử snapshot D2)
	$(TOOLS) python scripts/upload_accepted_fixture.py

stream: ## Chạy Spark Structured Streaming trên cụm Spark (src/streaming/job.py)
	$(SPARK_SUBMIT) $(APPS)/streaming/job.py

spark-shell: ## Mở PySpark shell kết nối cụm Spark
	$(DC) exec spark-master /opt/spark/bin/pyspark

# ---------- Vận hành & Kiểm chứng vấn đáp ----------
chaos: ## Chạy Chaos Demo 4 tình huống (tráo ID TX004->TX999, lệch $0.01, replay, compaction)
	$(TOOLS) python scripts/demo_chaos.py

chaos-live: ## Chạy Chaos Demo trên HDFS thật và tự dọn thư mục tạm sau khi xong
	$(TOOLS) python scripts/demo_chaos.py --live --cleanup

compact: ## Gộp tệp nhỏ HDFS processed/accepted (VD: RUN_ID=run_... make compact)
	$(TOOLS) python scripts/compact_accepted.py $(RUN_ID)

rollback: ## Khôi phục bản dự phòng *.prev.* thành bản công bố chính (xác thực SHA-256)
	$(TOOLS) python scripts/rollback_snapshot.py

.PHONY: help up down reset ps logs init smoke venv test test-spark lint produce fx fixture-hdfs stream spark-shell chaos chaos-live compact rollback
