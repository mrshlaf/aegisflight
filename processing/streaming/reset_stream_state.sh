#!/bin/sh
# Wipe the speed-layer state for a clean benchmark / demo run:
#   checkpoints/aegisflight (Kafka offsets, dedup state, driver snapshots), data/silver, data/gold.
# Files are created by the container user (uid 185), so deletion runs inside a container as root.
# HBase rows are NOT touched (row keys are idempotent; truncate in the hbase shell if needed).
#
#   sh processing/streaming/reset_stream_state.sh
set -eu
docker stop aegis-spark-streaming >/dev/null 2>&1 || true
docker run --rm -u root -v "$(pwd)":/app apache/spark:3.5.3 sh -c \
  'rm -rf /app/checkpoints/aegisflight /app/data/silver /app/data/gold /app/data/hbase_mirror &&
   mkdir -p /app/checkpoints /app/data && chmod -R a+rwX /app/checkpoints /app/data'
echo "Speed-layer state cleared. Start again with:"
echo "  docker compose -f docker-compose.yml -f processing/streaming/docker-compose.streaming.yml up -d spark-streaming"
