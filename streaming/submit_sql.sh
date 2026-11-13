#!/usr/bin/env bash
set -euo pipefail

JM_HOST="${FLINK_JM_HOST:-flink-jobmanager}"
JM_PORT="${FLINK_JM_PORT:-8081}"

echo "Waiting for Flink JobManager REST endpoint at http://${JM_HOST}:${JM_PORT}..."
for _ in $(seq 1 45); do
  if curl -fsS "http://${JM_HOST}:${JM_PORT}/overview" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

echo "Submitting Flink 2.0 SQL streaming lakehouse pipeline..."
/opt/flink/bin/sql-client.sh embedded \
  -Drest.address="${JM_HOST}" \
  -Drest.port="${JM_PORT}" \
  -f /opt/flink/sql/lakehouse_streaming.sql
