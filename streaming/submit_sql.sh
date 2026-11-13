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

echo "Checking existing Flink streaming jobs on http://${JM_HOST}:${JM_PORT}/jobs/overview..."
JOBS_JSON=$(curl -fsS "http://${JM_HOST}:${JM_PORT}/jobs/overview" || echo '{"jobs":[]}')
TABLE_OK=0
if curl -fsS "http://iceberg-rest:8181/v1/namespaces/flink_stream/tables/rt_stop_arrivals" >/dev/null 2>&1; then
  TABLE_OK=1
fi

if echo "${JOBS_JSON}" | grep -q '"state":"RUNNING"' && [ "${TABLE_OK}" -eq 1 ]; then
  echo "Flink streaming job and Iceberg sink table already active; skipping duplicate submission."
  exit 0
fi

# Cancel any stale/restarting jobs if catalog was reset
for JID in $(echo "${JOBS_JSON}" | grep -oE '"jid":"[0-9a-f]+"' | cut -d'"' -f4); do
  curl -fsSX PATCH "http://${JM_HOST}:${JM_PORT}/jobs/${JID}?mode=cancel" >/dev/null 2>&1 || true
done

echo "Submitting Flink 2.0 SQL streaming lakehouse pipeline..."
/opt/flink/bin/sql-client.sh embedded \
  -Drest.address="${JM_HOST}" \
  -Drest.port="${JM_PORT}" \
  -f /opt/flink/sql/lakehouse_streaming.sql
