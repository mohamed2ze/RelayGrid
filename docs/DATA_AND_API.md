# Data Model & Interface Contracts: RelayGrid

## 1. PostgreSQL 17 Schema (`migrations/0001_init.up.sql`)

```sql
CREATE TABLE tenants (
  id         UUID PRIMARY KEY,
  name       TEXT NOT NULL UNIQUE,
  status     TEXT NOT NULL CHECK (status IN ('ACTIVE','SUSPENDED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
  id         UUID PRIMARY KEY,
  tenant_id  UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  key_prefix TEXT NOT NULL,
  key_hash   BYTEA NOT NULL UNIQUE, -- HMAC-SHA256(server_pepper, raw_key)
  scope      TEXT NOT NULL CHECK (scope IN ('ingest','manage','read')),
  revoked_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE endpoints (
  id                UUID PRIMARY KEY,
  tenant_id         UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  url               TEXT NOT NULL,
  event_types       TEXT[] NOT NULL,         -- e.g. {'order.paid','order.*'}
  secret_ciphertext BYTEA NOT NULL,          -- AES-256-GCM encrypted whsec_...
  secret_nonce      BYTEA NOT NULL,
  status            TEXT NOT NULL CHECK (status IN ('ACTIVE','PAUSED')),
  max_rps           INT NOT NULL DEFAULT 50 CHECK (max_rps BETWEEN 1 AND 1000),
  max_concurrency   INT NOT NULL DEFAULT 10 CHECK (max_concurrency BETWEEN 1 AND 50),
  max_attempts      INT NOT NULL DEFAULT 5  CHECK (max_attempts BETWEEN 1 AND 10),
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_endpoints_tenant_active
  ON endpoints (tenant_id) WHERE status = 'ACTIVE';

CREATE TABLE events (
  id              UUID PRIMARY KEY,
  tenant_id       UUID NOT NULL REFERENCES tenants(id),
  idempotency_key TEXT NOT NULL,
  event_type      TEXT NOT NULL,
  payload         JSONB NOT NULL,
  trace_context   TEXT,                      -- W3C traceparent
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, idempotency_key)
);

CREATE TABLE outbox_records (
  id           UUID PRIMARY KEY,
  event_id     UUID NOT NULL REFERENCES events(id) ON DELETE CASCADE,
  tenant_id    UUID NOT NULL,
  event_type   TEXT NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ
);
CREATE INDEX idx_outbox_unpublished
  ON outbox_records (created_at) WHERE published_at IS NULL;

CREATE TABLE deliveries (
  id              UUID PRIMARY KEY,
  event_id        UUID NOT NULL REFERENCES events(id) ON DELETE CASCADE,
  endpoint_id     UUID NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
  tenant_id       UUID NOT NULL,
  status          TEXT NOT NULL CHECK (status IN ('PENDING','RETRY_SCHEDULED','DELIVERED','DLQ')),
  attempt_count   INT NOT NULL DEFAULT 0,
  next_attempt_at TIMESTAMPTZ,
  last_error      TEXT,
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (event_id, endpoint_id)
);
CREATE INDEX idx_deliveries_dlq
  ON deliveries (tenant_id, endpoint_id, updated_at DESC) WHERE status = 'DLQ';

CREATE TABLE delivery_attempts (
  id               UUID PRIMARY KEY,
  delivery_id      UUID NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
  attempt_number   INT NOT NULL,
  worker_id        TEXT NOT NULL,
  http_status      INT,
  latency_ms       INT NOT NULL,
  outcome          TEXT NOT NULL CHECK (outcome IN ('SUCCEEDED','FAILED_RETRYABLE','FAILED_PERMANENT','RATE_LIMITED','CIRCUIT_OPEN')),
  response_snippet TEXT,                     -- truncated <= 4 KiB
  trace_id         TEXT,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

## 2. State Machines

- **`outbox_records`:** `published_at IS NULL` -> Relay claims via `SELECT ... FOR UPDATE SKIP LOCKED` -> JetStream publish succeeds -> `published_at = now()`.
- **`deliveries`:**
  - `PENDING` -> `DELIVERED` (on `2xx` HTTP response)
  - `PENDING` / `RETRY_SCHEDULED` -> `RETRY_SCHEDULED` (on `408`/`429`/`5xx`/transport error while `attempt_count < max_attempts`)
  - `PENDING` / `RETRY_SCHEDULED` -> `DLQ` (on non-retryable `4xx` or `attempt_count >= max_attempts`)
  - `DLQ` -> `PENDING` (on explicit operator replay, resetting retry budget for the replay cycle)
- **Redis Circuit Breaker (`cb:ep:<endpoint_id>`):**
  - `CLOSED` -> `OPEN` (after `5` consecutive `5xx`/timeout failures within `60 s`)
  - `OPEN` -> `HALF_OPEN` (after `30 s` cooldown expires; allows exactly `1` probe dispatch)
  - `HALF_OPEN` -> `CLOSED` (probe returns `2xx`) or `OPEN` (probe fails)

## 3. Redis Key & Lua Contracts

- **Token Bucket (`rate:ep:<endpoint_id>`):** Atomic Lua script refills tokens based on elapsed time (`max_rps`, burst = `max_rps`), returns `{allowed (0|1), retry_after_ms}`.
- **Circuit Breaker (`cb:ep:<endpoint_id>`):** Hash `{state, failures, window_start_ms, open_until_ms, probe_in_flight}` updated atomically via Lua scripts (`Allow()`, `RecordSuccess()`, `RecordFailure()`).
- **Live Stream Pub/Sub (`relaygrid:stream:deliveries`):** Workers publish JSON transition frames; `relay-api` subscribers forward matching frames to connected SSE clients.

## 4. HTTP REST Contracts

All error responses use **RFC 9457** (`Content-Type: application/problem+json`):
```json
{
  "type": "https://relaygrid.dev/errors/payload-too-large",
  "title": "Payload exceeds 262144 bytes",
  "status": 413,
  "code": "PAYLOAD_TOO_LARGE",
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"
}
```

### Event Ingestion: `POST /v1/events`
- **Headers:** `Authorization: Bearer rg_live_...`, `Idempotency-Key: <1..128 chars>`, `Content-Type: application/json`, optional `traceparent`.
- **Request:**
  ```json
  {
    "event_type": "order.paid",
    "payload": { "order_id": "ord_901", "amount_cents": 4990, "currency": "USD" }
  }
  ```
- **Response (`202 Accepted` new / `200 OK` deduplicated):**
  ```json
  {
    "event_id": "01941f2b-...",
    "idempotency_key": "ord-901",
    "status": "accepted",
    "deduplicated": false,
    "created_at": "2026-11-01T18:00:00Z"
  }
  ```

### Endpoints Control Plane (scope: `manage` or admin token)
- `POST /v1/endpoints` — creates endpoint (`url`, `event_types[]`, `max_rps`, `max_concurrency`, `max_attempts`), generates/encrypts `whsec_...`, returns plaintext secret **once** on creation.
- `GET /v1/endpoints` / `PATCH /v1/endpoints/{id}` (pause/resume/limits) / `POST /v1/endpoints/{id}/rotate-secret`.

### DLQ Control Plane (scope: `manage` / `read` or admin token)
- `GET /v1/dlq?tenant_id=&endpoint_id=&event_type=&from=&to=&cursor=`
- `POST /v1/dlq/replay`:
  - Request: `{"endpoint_id": "...", "event_type": "order.paid", "limit": 100}`
  - Response (`202 Accepted`): `{"requeued_count": 42, "replay_job_id": "..."}`

### Real-Time SSE Stream: `GET /v1/stream/deliveries?tenant_id=&endpoint_id=`
- `Content-Type: text/event-stream`
- Emits heartbeats every 15 s and events:
  ```text
  event: delivery_update
  data: {"delivery_id":"...","event_id":"...","endpoint_id":"...","status":"RETRY_SCHEDULED","attempt":2,"http_status":503,"latency_ms":42,"trace_id":"...","ts":"2026-11-01T18:00:01Z"}
  ```

### Health & Metrics
- `GET /healthz` — process liveness (`200 OK`).
- `GET /readyz` — checks PostgreSQL (required -> `503` if down), NATS, and Redis (`DEGRADED` detail if degraded).
- `GET /metrics` — Prometheus exposition format.

## 5. gRPC Contract (`proto/relay/v1/ingest.proto`)

- `service IngestService { rpc PublishEvent(PublishEventRequest) returns (PublishEventResponse); }`
- Carries tenant bearer key in gRPC metadata (`authorization`), `idempotency_key`, `event_type`, `payload_json` bytes (`<= 256 KiB`), and `traceparent` via OTel gRPC interceptor (`otelgrpc`).

## 6. Outgoing Signed Webhook Contract

- **Method:** `POST <endpoint.url>`
- **Headers:**
  - `Content-Type: application/json`
  - `User-Agent: RelayGrid-Webhook/1.0`
  - `X-Relay-Event-Id: <event_id>`
  - `X-Relay-Delivery-Id: <delivery_id>`
  - `X-Relay-Event-Type: <event_type>`
  - `X-Relay-Timestamp: <unix_seconds>`
  - `X-Relay-Signature: t=<unix_seconds>,v1=<hex_hmac_sha256>`
  - `traceparent: <w3c_traceparent>`
- **Signature Input:** `HMAC_SHA256(secret, "<unix_seconds>.<raw_body_bytes>")`
- **Body Envelope:** `{"id":"<event_id>","type":"<event_type>","created_at":"<rfc3339>","data":{...}}`

## 7. CLI Contract (`relayctl`)

- `relayctl tenant create --name acme`
- `relayctl key create --tenant <id> --scope ingest`
- `relayctl endpoint create --tenant <id> --url https://... --events order.paid,order.* --rps 50`
- `relayctl event publish --type order.paid --key ord-901 --data '{"order_id":"ord_901"}'`
- `relayctl dlq list --endpoint <id>`
- `relayctl dlq replay --endpoint <id> --limit 100`
- `relayctl verify-signature --secret whsec_... --header "$SIG" --body-file payload.json`
