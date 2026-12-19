#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${RELAYGRID_URL:-http://127.0.0.1:8080}"
ADMIN_TOKEN="${RELAY_ADMIN_TOKEN:-dev-admin-token-change-me-0123456}"
MOCK_SINK_URL="${MOCK_SINK_URL:-http://mock-sink:9090/webhook}"
MOCK_CONTROL_URL="${MOCK_SINK_CONTROL_URL:-http://127.0.0.1:9090}"

echo "Seeding tenant acme-shop at ${BASE_URL}..."
TENANT_JSON="$(curl -sf -X POST "${BASE_URL}/v1/tenants" \
  -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{"name":"acme-shop"}' || curl -sf "${BASE_URL}/v1/tenants" -H "Authorization: Bearer ${ADMIN_TOKEN}")"

TENANT_ID="$(echo "${TENANT_JSON}" | node -e 'const d = JSON.parse(require("fs").readFileSync(0,"utf8")); console.log(d.id ?? (d.items?.find(t=>t.name==="acme-shop")?.id ?? ""));')"
if [ -z "${TENANT_ID}" ]; then
  echo "Failed to resolve tenant acme-shop ID" >&2
  exit 1
fi

KEY_JSON="$(curl -sf -X POST "${BASE_URL}/v1/tenants/${TENANT_ID}/keys" \
  -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{"scope":"ingest"}')"
INGEST_KEY="$(echo "${KEY_JSON}" | node -e 'console.log(JSON.parse(require("fs").readFileSync(0,"utf8")).api_key);')"

EP1_JSON="$(curl -sf -X POST "${BASE_URL}/v1/endpoints" \
  -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  -H "Content-Type: application/json" \
  -d "{\"tenant_id\":\"${TENANT_ID}\",\"url\":\"${MOCK_SINK_URL}\",\"event_types\":[\"order.paid\",\"order.*\"],\"max_rps\":100,\"max_concurrency\":10,\"max_attempts\":5}")"
EP1_SECRET="$(echo "${EP1_JSON}" | node -e 'console.log(JSON.parse(require("fs").readFileSync(0,"utf8")).signing_secret);')"

curl -sf -X POST "${MOCK_CONTROL_URL}/control/secret" \
  -H "Content-Type: application/json" \
  -d "{\"secret\":\"${EP1_SECRET}\"}" >/dev/null || true

curl -sf -X POST "${BASE_URL}/v1/endpoints" \
  -H "Authorization: Bearer ${ADMIN_TOKEN}" \
  -H "Content-Type: application/json" \
  -d "{\"tenant_id\":\"${TENANT_ID}\",\"url\":\"${MOCK_SINK_URL}\",\"event_types\":[\"billing.*\"],\"max_rps\":50,\"max_concurrency\":5,\"max_attempts\":3}" >/dev/null

echo "Seed complete."
echo "TENANT_ID=${TENANT_ID}"
echo "RELAYGRID_INGEST_KEY=${INGEST_KEY}"
echo "Console: ${BASE_URL} (use RELAY_ADMIN_TOKEN)"
echo "Jaeger:  http://127.0.0.1:16686"
