#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [ -f "${ROOT_DIR}/.env" ]; then
  set -a
  # shellcheck disable=SC1091
  . "${ROOT_DIR}/.env"
  set +a
fi

BASE_URL="${RELAYGRID_URL:-http://127.0.0.1:8081}"
COUNT="${COUNT:-50}"
ADMIN_TOKEN="${RELAY_ADMIN_TOKEN:-dev-admin-token-change-me-0123456}"
INGEST_KEY="${RELAYGRID_INGEST_KEY:-}"
TENANT_ID="${TENANT_ID:-}"

if [ -z "${INGEST_KEY}" ] && [ -z "${TENANT_ID}" ]; then
  TENANT_ID="$(curl -sf "${BASE_URL}/v1/tenants" -H "Authorization: Bearer ${ADMIN_TOKEN}" | node -e 'const d = JSON.parse(require("fs").readFileSync(0,"utf8")); console.log(d.items?.find(t=>t.name==="acme-shop")?.id ?? d.items?.[0]?.id ?? "");')"
fi

RUN_ID="$(date +%s)"
echo "Publishing ${COUNT} order.paid events (run=${RUN_ID})..."
for i in $(seq 1 "${COUNT}"); do
  KEY="demo-${RUN_ID}-${i}"
  if [ -n "${INGEST_KEY}" ]; then
    curl -sf -X POST "${BASE_URL}/v1/events" \
      -H "Authorization: Bearer ${INGEST_KEY}" \
      -H "Idempotency-Key: ${KEY}" \
      -H "Content-Type: application/json" \
      -d "{\"event_type\":\"order.paid\",\"payload\":{\"order_id\":\"${KEY}\",\"amount_cents\":$((1000 + i * 100)),\"currency\":\"USD\"}}" >/dev/null &
  else
    curl -sf -X POST "${BASE_URL}/v1/events" \
      -H "Authorization: Bearer ${ADMIN_TOKEN}" \
      -H "X-Tenant-Id: ${TENANT_ID}" \
      -H "Idempotency-Key: ${KEY}" \
      -H "Content-Type: application/json" \
      -d "{\"event_type\":\"order.paid\",\"payload\":{\"order_id\":\"${KEY}\",\"amount_cents\":$((1000 + i * 100)),\"currency\":\"USD\"}}" >/dev/null &
  fi
done
wait
echo "Burst complete: ${COUNT} events submitted."
