#!/usr/bin/env bash
# Format NameNode ở lần chạy đầu (volume rỗng), các lần sau chỉ khởi động.
set -euo pipefail

NAME_DIR=/hadoop/dfs/name

if [ ! -d "$NAME_DIR/current" ]; then
  echo "Format NameNode tại $NAME_DIR"
  hdfs namenode -format -nonInteractive -force
fi

exec hdfs namenode
