# Môi trường Python cho các lệnh chạy ngoài Spark/Airflow: producer, lấy tỷ giá, smoke test, pytest, ruff.
# Chạy trong mạng Docker nên mọi máy (Windows, macOS, Linux) chỉ cần Docker, không cần cài Python.
# Build context là gốc repo (xem service "tools" trong docker-compose.yml).
FROM python:3.10-slim

# tzdata: zoneinfo cần dữ liệu múi giờ Asia/Ho_Chi_Minh
RUN apt-get update \
 && apt-get install -y --no-install-recommends tzdata \
 && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:0.13 /uv /usr/local/bin/uv

# venv đặt ngoài /app để không đụng .venv của máy host khi mount repo vào /app.
# PYTHONDONTWRITEBYTECODE: không tạo __pycache__ (thuộc root) trong repo đã mount.
ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_PYTHON_DOWNLOADS=never \
    UV_LINK_MODE=copy \
    PATH=/opt/venv/bin:$PATH \
    PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TZ=Asia/Ho_Chi_Minh

WORKDIR /app

# Cài dependency (gồm nhóm dev: pytest, ruff) theo đúng uv.lock. Không cài nhóm streaming (pyspark),
# vì Spark chạy trong cụm Spark.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project
