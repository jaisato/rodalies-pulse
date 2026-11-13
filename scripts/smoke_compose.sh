#!/usr/bin/env bash
set -euo pipefail

echo "[1/6] Waiting for Gold DuckDB & FastAPI /health at http://127.0.0.1:18085/health ..."
for _ in $(seq 1 45); do
  if curl -fsS http://127.0.0.1:18085/health | grep -q '"warehouse_ready":true'; then
    break
  fi
  sleep 2
done
curl -fsS http://127.0.0.1:18085/health | python3 -m json.tool

echo "[2/6] Verifying Schema Registry Avro subjects at http://127.0.0.1:18082/subjects ..."
SUBJECTS=$(curl -fsS http://127.0.0.1:18082/subjects)
echo "Registered subjects: ${SUBJECTS}"
echo "${SUBJECTS}" | grep -q "rodalies.raw.trip_updates-value"

echo "[3/6] Verifying Apache Flink 2.0 Cluster Overview & Running Streaming Job at http://127.0.0.1:18083/overview ..."
FLINK_OVERVIEW=$(curl -fsS http://127.0.0.1:18083/overview)
echo "${FLINK_OVERVIEW}" | python3 -m json.tool
echo "${FLINK_OVERVIEW}" | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['jobs-running']>=1 and d['jobs-failed']==0, f'Expected running Flink job, got {d}'"

echo "[4/6] Verifying Open Iceberg REST Catalog Time-Travel via FastAPI (/api/v1/lakehouse/snapshots) ..."
SNAP_JSON=$(curl -fsS http://127.0.0.1:18085/api/v1/lakehouse/snapshots)
FIRST_SNAP=$(echo "${SNAP_JSON}" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['snapshots'][0]['snapshot_id'])")
echo "Querying historical Iceberg snapshot_id=${FIRST_SNAP} ..."
curl -fsS "http://127.0.0.1:18085/api/v1/lakehouse/snapshots?snapshot_id=${FIRST_SNAP}" | python3 -m json.tool

echo "[5/6] Verifying Gold Line Status & Weather Attribution APIs ..."
curl -fsS http://127.0.0.1:18085/api/v1/lines/status | python3 -c "import sys,json; d=json.load(sys.stdin); assert d['count']>=9; print(f'Verified {d[\"count\"]} Rodalies lines status')"
curl -fsS http://127.0.0.1:18085/api/v1/weather-attribution | python3 -c "import sys,json; d=json.load(sys.stdin); assert len(d['attribution'])>=1; print(f'Verified AEMET weather attribution across {len(d[\"attribution\"])} active lines')"

echo "[6/6] Verifying Evidence Analytics Portal at http://127.0.0.1:13080 & Dagster UI at http://127.0.0.1:13070 ..."
curl -fsS http://127.0.0.1:13080 | grep -q "Rodalies Pulse"
curl -fsSI http://127.0.0.1:13070 >/dev/null

echo "ALL DOCKER COMPOSE END-TO-END SMOKE CHECKS PASSED!"
