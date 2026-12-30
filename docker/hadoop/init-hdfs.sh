#!/usr/bin/env bash
# Tạo cây thư mục HDFS theo PROJECT.md mục 9. Chạy lại an toàn.
set -euo pipefail

BASE="${HDFS_BASE_PATH:-/credit_card}"

hdfs dfsadmin -safemode wait

hdfs dfs -mkdir -p \
  "$BASE/reference/fx_rates" \
  "$BASE/processed/accepted" \
  "$BASE/audit/rejected" \
  "$BASE/audit/fraud" \
  "$BASE/audit/reconciliation" \
  "$BASE/checkpoints" \
  "$BASE/reports/readiness" \
  "$BASE/reports/staging" \
  "$BASE/reports/snapshots" \
  "$BASE/reports/published"

hdfs dfs -chmod -R 777 "$BASE"
hdfs dfs -ls -R "$BASE"
echo "HDFS init OK: $BASE"
