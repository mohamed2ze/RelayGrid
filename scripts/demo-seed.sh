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
ADMIN_TOKEN="${RELAY_ADMIN_TOKEN:-dev-admin-token-change-me-0123456}"
MOCK_SINK_URL="${MOCK_SINK_URL:-http://mock-sink:9090/webhook}"
MOCK_CONTROL_URL="${MOCK_SINK_CONTROL_URL:-http://127.0.0.1:9090}"
MOCK_CONTROL_TOKEN="${MOCK_SINK_CONTROL_TOKEN:-dev-control-token-local-only-change-this}"

AUTH_HEADER="Authorization: Bearer ${ADMIN_TOKEN}"
CONTROL_AUTH_HEADER="Authorization: Bearer ${MOCK_CONTROL_TOKEN}"

echo "Seeding tenant acme-shop at ${BASE_URL}..."
TENANT_JSON="$(curl -sf -X POST "${BASE_URL}/v1/tenants" \
  -H "${AUTH_HEADER}" \
  -H "Content-Type: application/json" \
  -d '{"name":"acme-shop"}' || curl -sf "${BASE_URL}/v1/tenants" -H "${AUTH_HEADER}")"

TENANT_ID="$(TENANT_JSON="${TENANT_JSON}" node -e '
const d = JSON.parse(process.env.TENANT_JSON || "{}");
console.log(d.id ?? (d.items?.find((t) => t.name === "acme-shop")?.id ?? ""));
')"
if [ -z "${TENANT_ID}" ]; then
  echo "Failed to resolve tenant acme-shop ID" >&2
  exit 1
fi

INGEST_KEY="${RELAYGRID_INGEST_KEY:-}"
if [ -z "${INGEST_KEY}" ]; then
  KEYS_JSON="$(curl -sf "${BASE_URL}/v1/tenants/${TENANT_ID}/keys" -H "${AUTH_HEADER}")"
  HAS_INGEST_KEY="$(KEYS_JSON="${KEYS_JSON}" node -e '
const d = JSON.parse(process.env.KEYS_JSON || "{}");
const exists = (d.items || []).some((k) => k.scope === "ingest" && !k.revoked_at);
console.log(exists ? "1" : "0");
')"
  if [ "${HAS_INGEST_KEY}" = "1" ]; then
    echo "Existing ingest key found for acme-shop; skipping key creation (set RELAYGRID_INGEST_KEY to reuse it)." >&2
  else
    KEY_JSON="$(curl -sf -X POST "${BASE_URL}/v1/tenants/${TENANT_ID}/keys" \
      -H "${AUTH_HEADER}" \
      -H "Content-Type: application/json" \
      -d '{"scope":"ingest"}')"
    INGEST_KEY="$(KEY_JSON="${KEY_JSON}" node -e 'console.log(JSON.parse(process.env.KEY_JSON || "{}").api_key || "");')"
  fi
fi

ENDPOINTS_JSON="$(curl -sf "${BASE_URL}/v1/endpoints?tenant_id=${TENANT_ID}" -H "${AUTH_HEADER}")"

# Create the endpoint only when an endpoint with the same URL and event types
# does not already exist; existing endpoints are left untouched (idempotent seed).
ensure_endpoint() {
  local events_json="$1"
  local max_rps="$2"
  local max_conc="$3"
  local max_attempts="$4"
  LAST_ENDPOINT_ID=""
  LAST_ENDPOINT_SECRET=""

  LAST_ENDPOINT_ID="$(EP_LIST_JSON="${ENDPOINTS_JSON}" EXPECTED_EVENTS="${events_json}" EXPECTED_URL="${MOCK_SINK_URL}" node -e '
const d = JSON.parse(process.env.EP_LIST_JSON || "{}");
const want = JSON.parse(process.env.EXPECTED_EVENTS || "[]");
const norm = (a) => [...a].sort().join("|");
const found = (d.items || []).find(
  (ep) => ep.url === process.env.EXPECTED_URL && norm(ep.event_types || []) === norm(want),
);
process.stdout.write(found?.id ?? "");
')"
  if [ -n "${LAST_ENDPOINT_ID}" ]; then
    return 0
  fi

  local payload
  payload="$(TENANT_ID="${TENANT_ID}" EVENTS_JSON="${events_json}" URL="${MOCK_SINK_URL}" RPS="${max_rps}" CONC="${max_conc}" ATTEMPTS="${max_attempts}" node -e '
const events = JSON.parse(process.env.EVENTS_JSON || "[]");
console.log(JSON.stringify({
  tenant_id: process.env.TENANT_ID,
  url: process.env.URL,
  event_types: events,
  max_rps: Number(process.env.RPS),
  max_concurrency: Number(process.env.CONC),
  max_attempts: Number(process.env.ATTEMPTS),
}));
')"
  local response
  response="$(curl -sf -X POST "${BASE_URL}/v1/endpoints" \
    -H "${AUTH_HEADER}" \
    -H "Content-Type: application/json" \
    -d "${payload}")"
  LAST_ENDPOINT_ID="$(RESPONSE="${response}" node -e 'console.log(JSON.parse(process.env.RESPONSE || "{}").id || "");')"
  LAST_ENDPOINT_SECRET="$(RESPONSE="${response}" node -e 'console.log(JSON.parse(process.env.RESPONSE || "{}").signing_secret || "");')"
}

ensure_endpoint '["order.paid","order.*"]' 100 10 5
EP1_ID="${LAST_ENDPOINT_ID}"
EP1_SECRET="${LAST_ENDPOINT_SECRET}"

if [ -n "${EP1_SECRET}" ]; then
  curl -sf -X POST "${MOCK_CONTROL_URL}/control/secret" \
    -H "${CONTROL_AUTH_HEADER}" \
    -H "Content-Type: application/json" \
    -d "{\"secret\":\"${EP1_SECRET}\"}" >/dev/null
else
  echo "Primary endpoint already exists; leaving mock-sink signing secret unchanged." >&2
fi

ensure_endpoint '["billing.*"]' 50 5 3

echo "Seed complete."
echo "TENANT_ID=${TENANT_ID}"
echo "RELAYGRID_INGEST_KEY=${INGEST_KEY}"
echo "ENDPOINT_ID=${EP1_ID}"
echo "Console: ${BASE_URL} (use RELAY_ADMIN_TOKEN)"
echo "Jaeger:  http://127.0.0.1:16686"
