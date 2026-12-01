#!/usr/bin/env bash
# Tạo các topic trong TOPICS (xem config/kafka-init.env). Chạy lại an toàn.
set -euo pipefail

BIN=/opt/kafka/bin
IFS=',' read -ra ITEMS <<< "${TOPICS:?TOPICS chưa được đặt}"

for item in "${ITEMS[@]}"; do
  name="${item%%:*}"
  partitions="${item##*:}"
  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP_SERVER" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor 1
  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP_SERVER" --describe --topic "$name"
done
