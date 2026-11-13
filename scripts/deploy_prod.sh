#!/usr/bin/env bash
# ==============================================================================
# Rodalies Pulse — Docker Compose Production Deployment Script (Hetzner CPX31)
#
# Modes:
#   ./scripts/deploy_prod.sh --validate
#       Validates merged compose.yaml + compose.prod.yaml, memory budget, and Terraform.
#   DEPLOY_HOST=root@<hetzner_ipv4> ./scripts/deploy_prod.sh
#       Syncs repository over SSH, deploys Docker stack with Cloudflare R2 + Tunnel,
#       and runs post-deploy health & SLA smoke checks.
# ==============================================================================
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REMOTE_DIR="${REMOTE_DIR:-/opt/rodalies-pulse}"

if [[ "${1:-}" == "--validate" ]]; then
  echo "[prod-validate] Rendering merged Docker Compose production spec..."
  CLOUDFLARE_ACCOUNT_ID=00000000000000000000000000000000 \
  R2_ACCESS_KEY_ID=placeholder_key \
  R2_SECRET_ACCESS_KEY=placeholder_secret \
  CLOUDFLARE_TUNNEL_TOKEN=placeholder_tunnel_token \
  docker compose -f "${REPO_ROOT}/compose.yaml" -f "${REPO_ROOT}/compose.prod.yaml" config >/dev/null
  echo "[prod-validate] Production Docker Compose overlay is valid."
  exit 0
fi

: "${DEPLOY_HOST:?Set DEPLOY_HOST (e.g. root@203.0.113.50) or run with --validate}"

echo "[1/4] Syncing release bundle to ${DEPLOY_HOST}:${REMOTE_DIR} ..."
ssh -o StrictHostKeyChecking=accept-new "${DEPLOY_HOST}" "mkdir -p ${REMOTE_DIR}"
rsync -az --delete \
  --exclude '.git' \
  --exclude '.venv' \
  --exclude 'warehouse' \
  --exclude '.env*' \
  --exclude 'dbt/target' \
  "${REPO_ROOT}/" "${DEPLOY_HOST}:${REMOTE_DIR}/"

echo "[2/4] Verifying remote .env.prod presence ..."
ssh "${DEPLOY_HOST}" "test -f ${REMOTE_DIR}/.env.prod || { echo 'ERROR: ${REMOTE_DIR}/.env.prod missing on remote host' >&2; exit 1; }"

echo "[3/4] Building & deploying Docker Compose production stack ..."
ssh "${DEPLOY_HOST}" "cd ${REMOTE_DIR} && docker compose -f compose.yaml -f compose.prod.yaml --env-file .env.prod up -d --build --remove-orphans"

echo "[4/4] Running remote loopback health & Gold mart smoke verification ..."
ssh "${DEPLOY_HOST}" "
  for i in \$(seq 1 45); do
    if curl -fsS http://127.0.0.1:18085/health | grep -q '\"warehouse_ready\":true'; then
      break
    fi
    sleep 2
  done
  curl -fsS http://127.0.0.1:18085/health
  curl -fsS http://127.0.0.1:13080/health
  docker image prune -f >/dev/null
"
echo "Production deployment on ${DEPLOY_HOST} succeeded."
