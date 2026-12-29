# Data Model & Interface Contracts: RelayGrid

## 1. PostgreSQL 17 Schema & Migrations

Migrations are immutable, sequential, embedded SQL files applied by `internal/migrate` before the API serves traffic:

- `0001_init.up.sql` — tenants, API keys, endpoints, events, outbox, deliveries, delivery attempts, and base indexes.
- `0002_replay_and_indexes.up.sql` — targeted replay columns (`outbox_records.target_endpoint_id`, `replay_job_id`) and listing indexes.
- `0003_reliability.up.sql` — outbox claim leases/backoff columns, delivery claim fencing/replay epoch columns, and attempt uniqueness.

### 0001 Base Tables (abridged)

```sql
CREATE TABLE tenants (
  id UUID PRIMARY KEY, name TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL CHECK (status IN ('ACTIVE','SUSPENDED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
  id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  key_prefix TEXT NOT NULL,
  key_hash BYTEA NOT NULL UNIQUE, -- HMAC-SHA256(RELAY_KEY_PEPPER, raw_key)
  scope TEXT NOT NULL CHECK (scope IN ('ingest','manage','read')),
  revoked_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE endpoints (
  id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  url TEXT NOT NULL,
  event_types TEXT[] NOT NULL,         -- exact, '*' or trailing '<prefix>.*'
  secret_ciphertext BYTEA NOT NULL,    -- AES-256-GCM encrypted whsec_...
  secret_nonce BYTEA NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('ACTIVE','PAUSED')),
  max_rps INT NOT NULL DEFAULT 50 CHECK (max_rps BETWEEN 1 AND 1000),
  max_concurrency INT NOT NULL DEFAULT 10 CHECK (max_concurrency BETWEEN 1 AND 50),
  max_attempts INT NOT NULL DEFAULT 5 CHECK (max_attempts BETWEEN 1 AND 10),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE events (
  id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL REFERENCES tenants(id),
  idempotency_key TEXT NOT NULL,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL,
  trace_context TEXT,                  -- active server W3C traceparent
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, idempotency_key)
);

CREATE TABLE outbox_records (
  id UUID PRIMARY KEY,
  event_id UUID NOT NULL REFERENCES events(id) ON DELETE CASCADE,
  tenant_id UUID NOT NULL,
  event_type TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ
);

CREATE TABLE deliveries (
  id UUID PRIMARY KEY,
  event_id UUID NOT NULL REFERENCES events(id) ON DELETE CASCADE,
  endpoint_id UUID NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
  tenant_id UUID NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('PENDING','RETRY_SCHEDULED','DELIVERED','DLQ')),
  attempt_count INT NOT NULL DEFAULT 0,
  next_attempt_at TIMESTAMPTZ,
  last_error TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (event_id, endpoint_id)
);

CREATE TABLE delivery_attempts (
  id UUID PRIMARY KEY,
  delivery_id UUID NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
  attempt_number INT NOT NULL,
  worker_id TEXT NOT NULL,
  http_status INT,
  latency_ms INT NOT NULL,
  outcome TEXT NOT NULL CHECK (outcome IN ('SUCCEEDED','FAILED_RETRYABLE','FAILED_PERMANENT','RATE_LIMITED','CIRCUIT_OPEN')),
  response_snippet TEXT,               -- sanitized, truncated <= 4 KiB
  trace_id TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### 0002 Replay & Listing Delta

```sql
ALTER TABLE outbox_records
  ADD COLUMN target_endpoint_id UUID REFERENCES endpoints(id) ON DELETE CASCADE,
  ADD COLUMN replay_job_id UUID;

CREATE INDEX idx_api_keys_tenant_created ON api_keys (tenant_id, created_at DESC);
CREATE INDEX idx_deliveries_tenant_updated ON deliveries (tenant_id, updated_at DESC);
CREATE INDEX idx_delivery_attempts_delivery_created ON delivery_attempts (delivery_id, created_at DESC);
CREATE INDEX idx_events_tenant_created ON events (tenant_id, created_at DESC);
```

### 0003 Reliability Delta

```sql
ALTER TABLE outbox_records
  ADD COLUMN claimed_at TIMESTAMPTZ,
  ADD COLUMN claimed_until TIMESTAMPTZ,
  ADD COLUMN claim_token UUID,
  ADD COLUMN publish_attempts INT NOT NULL DEFAULT 0,
  ADD COLUMN next_publish_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  ADD COLUMN last_publish_error TEXT;
CREATE INDEX idx_outbox_claimable
  ON outbox_records (next_publish_at, created_at) WHERE published_at IS NULL;

ALTER TABLE deliveries
  ADD COLUMN replay_epoch INT NOT NULL DEFAULT 0,
  ADD COLUMN claim_token UUID,
  ADD COLUMN claimed_by TEXT,
  ADD COLUMN claimed_at TIMESTAMPTZ,
  ADD COLUMN claimed_until TIMESTAMPTZ;
CREATE INDEX idx_deliveries_claimable
  ON deliveries (updated_at) WHERE status IN ('PENDING', 'RETRY_SCHEDULED');

CREATE UNIQUE INDEX idx_delivery_attempts_delivery_attempt_num
  ON delivery_attempts (delivery_id, attempt_number);
```

### Migration Runner Contract

- `schema_migrations(version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ, checksum TEXT)` stores the SHA-256 hex digest of each applied `*.up.sql` file.
- A PostgreSQL session advisory lock with key `0x72656c6179677264` serializes concurrent API startup migrations.
- Already-applied files are verified before any new migration runs; a non-empty checksum mismatch fails closed. Legacy rows with NULL/empty checksums are backfilled once from the current file.
- Each pending migration executes in its own transaction together with its `schema_migrations` insert. Never edit an applied migration; add a new sequential file instead.

## 2. State Machines & Fencing

- **`outbox_records`:**
  - Unpublished row with `next_publish_at <= now()` and no active lease (`claimed_until IS NULL OR claimed_until <= now()`) is claimed in a short transaction via `FOR UPDATE SKIP LOCKED` with a new `claim_token` and lease.
  - Publish happens outside the row lock with a per-publish timeout (`5 s` default) and `Nats-Msg-Id = outbox_id`.
  - Success marks `published_at = now()` only where `claim_token` matches and `published_at IS NULL`; partial batch progress is preserved.
  - Failure clears the claim, increments `publish_attempts`, stores `last_publish_error`, and sets `next_publish_at` with exponential backoff (`500 ms` doubling, capped at `30 s`). Unprocessed claims are released with token matching. Expired leases are reclaimable.
- **`deliveries`:**
  - Claim updates atomically match `status IN ('PENDING','RETRY_SCHEDULED')`, due `next_attempt_at`, and an expired/unclaimed lease, setting a new `claim_token`, `claimed_by`, and `claimed_until` (default `30 s`).
  - All state transitions and attempt inserts are fenced by `replay_epoch`, `claim_token`, `claimed_until > now()`, and non-terminal status. Terminal transitions are guarded. Paused/deferred work uses `RETRY_SCHEDULED`.
  - `PENDING` / `RETRY_SCHEDULED` -> `DELIVERED` on `2xx` (`SUCCEEDED`).
  - `PENDING` / `RETRY_SCHEDULED` -> `RETRY_SCHEDULED` on `408`/`429`/`5xx`/network failure while `attempt_count < max_attempts` (`FAILED_RETRYABLE`, `RATE_LIMITED`, `CIRCUIT_OPEN`); `Retry-After` is honored when valid, otherwise exponential backoff with full jitter.
  - `PENDING` / `RETRY_SCHEDULED` -> `DLQ` on non-retryable `4xx`/SSRF block (`FAILED_PERMANENT`) or when `attempt_count >= max_attempts` (`FAILED_PERMANENT`).
  - `DLQ` -> `PENDING` on explicit replay: resets `attempt_count`/`next_attempt_at`/`last_error`/claims, increments `replay_epoch`, and inserts targeted outbox rows for `ACTIVE` endpoints.
- **Redis Circuit Breaker (`cb:ep:<endpoint_id>`):**
  - `CLOSED` -> `OPEN` after `5` consecutive retryable endpoint failures (5xx, 408, timeout, network) within `60 s`.
  - `OPEN` -> `HALF_OPEN` after `30 s` cooldown, admitting exactly one probe with a lease; concurrent callers receive `RetryAfter`.
  - `HALF_OPEN` -> `CLOSED` when the active probe receives a `2xx` or neutral reachable response (`429`, non-retryable `4xx`); -> `OPEN` when the active probe fails.
  - Generation fencing: Redis tracks `generation`, `probe_generation`, `probe_in_flight`, and `probe_until_ms`. Every admission carries a generation token; only `CLOSED` admissions from the current generation or the active probe generation can mutate state. Stale pre-transition outcomes are ignored, and `OPEN` outcomes never extend cooldown. Worker shutdown releases an unsettled probe slot without closing or reopening. The in-process fallback mirrors this state machine.

## 3. Redis Key & Lua Contracts

- **Token Bucket (`rate:ep:<endpoint_id>`):** Atomic Lua script refills based on elapsed milliseconds (`max_rps` rate, burst = `max_rps`), persists `{tokens, ts}` (`120 s` TTL), and returns `{allowed (0|1), retry_after_ms}`. Local fallback cap is `max(1, max_rps / expected_workers)` capped at `5 rps`.
- **Circuit Breaker (`cb:ep:<endpoint_id>`):** Hash storing `{state, failures, window_start_ms, open_until_ms, generation, probe_in_flight, probe_until_ms, probe_generation}`. Atomic Lua scripts implement `Allow`, `RecordSuccess`, `RecordFailure`, `RecordNeutral`, and `ReleaseAdmission` with generation checks described above. Probe lease defaults to `15 s`.
- **Concurrency Leases (`conc:ep:<endpoint_id>`):** Redis sorted set of unique owner tokens scored by lease expiry (`30 s` default). Acquire atomically prunes expired scores (`ZREMRANGEBYSCORE`), checks `ZCARD < max_concurrency`, adds the owner (`ZADD`), and refreshes key TTL. Release removes only the matching owner token (`ZREM`); release uses a detached bounded context so shutdown does not leak capacity. Local fallback is an owner-tracked per-endpoint semaphore with resizable limits, idle eviction after 5 minutes, and a 4096-entry cap. A per-worker global dispatch semaphore (`WORKER_CONCURRENCY`) remains an outer bound.
- **Live Stream Pub/Sub (`relaygrid:stream:deliveries`):** Workers publish JSON transition frames; every API node subscribes and forwards matching frames to its SSE clients.

## 4. HTTP REST Contracts

### Conventions

- All error responses use **RFC 9457** (`Content-Type: application/problem+json; charset=utf-8`, `Cache-Control: no-store`):
  ```json
  {
    "type": "https://relaygrid.dev/errors/payload-too-large",
    "title": "Payload exceeds 262144 bytes",
    "status": 413,
    "code": "PAYLOAD_TOO_LARGE",
    "detail": "...",
    "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"
  }
  ```
- JSON request bodies are strict (`DisallowUnknownFields`, single JSON value) and bounded; unknown/malformed/trailing input returns `400 INVALID_JSON`, over-limit bodies return `413 PAYLOAD_TOO_LARGE`.
- Auth uses `Authorization: Bearer ...` with either `RELAY_ADMIN_TOKEN` (admin) or a scoped `rg_live_...` tenant key. Missing/invalid credentials return `401 UNAUTHORIZED`; insufficient scope returns `403 FORBIDDEN`; suspended tenant returns `403 TENANT_SUSPENDED`.
- Tenant keys are always confined to their authenticated tenant. Admin cross-tenant reads use an optional `tenant_id` query parameter and invalid UUIDs return `400 INVALID_TENANT_ID`. Cross-tenant resource lookups return `404 NOT_FOUND`.
- API responses set `Cache-Control: no-store`; security headers include CSP (`default-src 'self'`, `frame-ancestors 'none'`), `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, and `Referrer-Policy: no-referrer`.
- Unknown `/v1` routes return RFC 9457 `404 NOT_FOUND`; unsupported methods return `405 METHOD_NOT_ALLOWED`.
- Every `/v1` request passes an in-memory per-credential (SHA-256 of `Authorization`) or per-IP token-bucket ingress limiter before routing: default `2000 RPS` / `4000 burst` (`RATE_LIMIT_RPS` / `RATE_LIMIT_BURST`), returning `429 RATE_LIMITED` with `Retry-After`. Idle buckets expire after 10 minutes. This limiter is per API process and is separate from endpoint dispatch rate limits.
- Non-SSE `/v1` routes have buffered per-route timeouts: `15 s` for `/v1/events` and `/v1/dlq/replay`, `10 s` for `/v1/chaos/*` and all other `/v1` routes; timeout returns `504 REQUEST_TIMEOUT`. SSE connections are exempt.
- Optional CORS (`CORS_ALLOWED_ORIGINS`, comma-separated) echoes allowed origins for `Authorization, Content-Type, Idempotency-Key, traceparent` and `GET, POST, PATCH, DELETE, OPTIONS`.

### Identity & Config (any scope or admin)

- `GET /v1/me` -> `200 {"is_admin": bool, "scopes": ["admin"|"ingest"|"manage"|"read"], "tenant_id": "<uuid or empty>", "chaos_enabled": bool}`.
  `chaos_enabled` is true only for admin when `MOCK_SINK_CONTROL_URL` is configured (development/test only).
- `GET /v1/config` -> `200 {"jaeger_base_url": "..."}` (validated `JAEGER_BASE_URL`; default `http://127.0.0.1:16686`).

### Event Ingestion: `POST /v1/events` (scope: `ingest`; admin)

- Headers: `Authorization: Bearer ...`, `Idempotency-Key: <1..128 safe chars>`, `Content-Type: application/json`; optional `traceparent` is accepted by tracing middleware, but persisted `trace_context` uses the active server span's W3C `traceparent` (so a caller cannot forge trace linkage).
- Admin callers must supply `X-Tenant-Id: <tenant uuid>` (`400 INVALID_TENANT_ID` otherwise). Tenant keys cannot override tenant.
- Request body (max `262144` payload bytes + `4096` envelope allowance):
  ```json
  {"event_type": "order.paid", "payload": {"order_id": "ord_901", "amount_cents": 4990}}
  ```
- Validation: event type lowercase dot-separated segments (`1..128`), payload valid JSON object/value `<= 256 KiB`, idempotency key `1..128` of `[A-Za-z0-9._:/-]`.
- Response `202 Accepted` for new event or `200 OK` for duplicate `(tenant_id, idempotency_key)`:
  ```json
  {
    "event_id": "01941f2b-...",
    "idempotency_key": "ord-901",
    "status": "accepted",
    "deduplicated": false,
    "created_at": "2026-12-28T18:00:00Z"
  }
  ```
- Errors: `400 MISSING_IDEMPOTENCY_KEY`, `400 INVALID_REQUEST` (validation), `413 PAYLOAD_TOO_LARGE`, `503 STORAGE_UNAVAILABLE` + `Retry-After: 5`.
- New events atomically insert `events` + `outbox_records` + `pg_notify('outbox_events', ...)`; no broker call occurs in the request path.

### Tenant & API Key Lifecycle (admin only)

- `POST /v1/tenants` `{"name": "acme"}` -> `201` tenant.
- `GET /v1/tenants` -> `200 {"items": [...]}` (latest 100).
- `POST /v1/tenants/{id}/keys` `{"scope": "ingest"|"manage"|"read"}` -> `201` with plaintext `api_key` returned **once**.
- `GET /v1/tenants/{id}/keys` -> `200 {"items": [...]}` (metadata only; no plaintext keys).
- `DELETE /v1/tenants/{id}/keys/{keyId}` -> `204`.

### Endpoints Control Plane (scope: `manage`; reads allow `read`; admin)

- `POST /v1/endpoints` — fields: `url`, `event_types[]` (`1..50` patterns; exact, `*`, or trailing `<prefix>.*`), `max_rps` (`1..1000`, default `50`), `max_concurrency` (`1..50`, default `10`), `max_attempts` (`1..10`, default `5`). Tenant keys omit `tenant_id`; admin must pass a valid `tenant_id` (`400 INVALID_TENANT_ID`). Creates encrypted `whsec_...` and returns plaintext `signing_secret` **once** in the `201` response.
- `GET /v1/endpoints[?tenant_id=]` -> `200 {"items": [...]}` including endpoint circuit state (`circuit.state`, `circuit.failures`); admin without `tenant_id` lists all tenants.
- `PATCH /v1/endpoints/{id}` — partial update of `url`, `event_types`, `status` (`ACTIVE`/`PAUSED`), or limits. Admin may pass `tenant_id` or the endpoint owner is looked up; lookup/update is tenant-scoped.
- `POST /v1/endpoints/{id}/rotate-secret` -> `200` endpoint with new plaintext `signing_secret` returned once.
- Errors: `400 INVALID_ID`/`VALIDATION_ERROR`, `404 NOT_FOUND`, `409 CONFLICT`, `422 SSRF_BLOCKED` (generic detail for destination checks), `422 ENDPOINT_LIMIT_REACHED` (max `100` endpoints per tenant), `500 INTERNAL_ERROR`.

### Deliveries, DLQ & Stats (scope: `read` or `manage`)

- `GET /v1/deliveries` and `GET /v1/dlq` — shared filters; `/v1/dlq` forces `status=DLQ`:
  - `tenant_id` (admin optional; tenant keys forced to own tenant), `endpoint_id` (UUID), `status` (`PENDING|RETRY_SCHEDULED|DELIVERED|DLQ`, list only), `event_type` (exact match), `from`/`to` (RFC 3339 against `updated_at`), `limit` (`1..200`, default `50`), `cursor`.
  - Errors: `400 INVALID_TENANT_ID`, `INVALID_ID`, `INVALID_STATUS`, `INVALID_TIME`, `INVALID_LIMIT` (non-integer, `<= 0`, or `> 200`), `INVALID_CURSOR`.
  - Response `200 {"items": [DeliveryDTO...], "next_cursor": "..."}` using stable `(updated_at DESC, id DESC)` keyset pagination. Delivery DTO includes id/event/endpoint/tenant/event_type/idempotency_key/status/attempt_count/next_attempt_at/last_error/trace_context/updated_at.
- `GET /v1/deliveries/{id}` -> `200 {"delivery": DeliveryDTO, "attempts": [AttemptDTO...]}` ordered newest first (max 100); tenant-scoped and `404 NOT_FOUND` if absent/other tenant.
- `POST /v1/dlq/replay` (scope `manage`; admin) — request fields (all optional except admin bulk tenant rule): `tenant_id`, `delivery_id`, `endpoint_id`, `event_type`, `from`, `to`, `limit`.
  - Tenant key: `tenant_id` omitted or own tenant; invalid UUID `400 INVALID_TENANT_ID`; another tenant `403 TENANT_FORBIDDEN`; filter forced to own tenant.
  - Admin: bulk replay (no `delivery_id`) requires `tenant_id` (`400 TENANT_REQUIRED`); single `delivery_id` replay may omit `tenant_id`.
  - `limit < 0` -> `400 INVALID_LIMIT`; default `100`, capped at `500`. Invalid IDs/timestamps return `400 INVALID_ID` / `INVALID_TIME`.
  - In one transaction, selects `DLQ` deliveries belonging to `ACTIVE` endpoints with `FOR UPDATE SKIP LOCKED`, resets them to `PENDING` (budget `0`, error/next attempt/claims cleared, `replay_epoch + 1`), inserts targeted outbox rows tagged with `replay_job_id`, and emits `pg_notify`. Returns `202 {"requeued_count": N, "replay_job_id": "<uuidv7>"}`, including with `requeued_count: 0` when no rows match.
- `GET /v1/stats[?tenant_id=]` -> `200 {"pending": N, "retry_scheduled": N, "delivered": N, "dlq": N, "outbox_unpublished": N, "redis_degraded": bool}`; scoped as above.

### Real-Time SSE Stream: `GET /v1/stream/deliveries?tenant_id=&endpoint_id=`

- Scope: `read` or `manage` (admin may filter by `tenant_id`; tenant keys forced to own tenant).
- Headers: `Content-Type: text/event-stream`, `Cache-Control: no-cache`, `Connection: keep-alive`, `X-Accel-Buffering: no`.
- Caps: `256` global subscribers per API process and `8` per credential (credential ID derived from SHA-256 of the bearer token). Limit breach returns `429 SSE_LIMIT_REACHED` + `Retry-After: 5`. A closed hub returns `503 STREAM_UNAVAILABLE`.
- Sends `: connected`, `: heartbeat` every `15 s`, and frames:
  ```text
  event: delivery_update
  data: {"delivery_id":"...","event_id":"...","endpoint_id":"...","tenant_id":"...","event_type":"order.paid","status":"RETRY_SCHEDULED","attempt":2,"http_status":503,"latency_ms":42,"outcome":"FAILED_RETRYABLE","trace_id":"...","ts":"2026-12-28T18:00:01Z"}
  ```
- Hub shutdown closes subscriber channels so handlers exit before HTTP drain. Client disconnect unsubscribes and releases credential quota.

### Chaos Proxy (admin only; development/test when `MOCK_SINK_CONTROL_URL` is set)

- `GET /v1/chaos/status`, `POST /v1/chaos/mode` (`{"mode":"200|503|429|410|slow","delay_ms":N}`), `POST /v1/chaos/reset`.
- Forwards to mock-sink `/control/*` with `Authorization: Bearer <MOCK_SINK_CONTROL_TOKEN>` (when configured), `5 s` client timeout, `8 KiB` request cap, and `2 MiB` response cap. Unreachable sink returns `502 MOCK_SINK_UNAVAILABLE`.
- Routes are not registered at all when the control URL is unset (production always unsets it).

### Health, Readiness, Metrics & Static Console

- `GET /healthz` -> `200 {"status":"ok"}` (process liveness only).
- API `GET /readyz` (2 s dependency timeout) -> `{"status": "ready|degraded|unavailable", "checks": {"postgres": "ok|down", "nats": "ok|unavailable|degraded", "redis": "ok|degraded"}}`.
  - PostgreSQL down -> `503`, status `unavailable`.
  - NATS nil -> `nats: unavailable` and overall `degraded`; ping failure -> `nats: degraded` and overall `degraded`.
  - Redis ping failure -> `redis: degraded` and overall `degraded`.
  - HTTP `200` for `ready` and `degraded`; `503` for `unavailable`.
- Worker `GET /readyz` -> `{"status", "postgres", "nats", "loops", "redis"}`; `503` `unavailable` if PostgreSQL down, NATS unavailable, or either supervised loop stopped; otherwise `200` `ready` or `degraded` (Redis only).
- `GET /metrics` — Prometheus exposition on API (`:8080`) and workers (`:9092`); collectors are role-scoped (`relay-api`, `relay-worker`).
- Static SPA: `/assets/*` immutable (`Cache-Control: public, max-age=31536000, immutable`), missing assets return `404 NOT_FOUND`; `index.html` and other HTML are `no-cache`; non-API routes fall back to `index.html`; `/v1` 404/405 stay RFC 9457.

## 5. gRPC Contract (`proto/relay/v1/ingest.proto`)

- `service IngestService { rpc PublishEvent(PublishEventRequest) returns (PublishEventResponse); }`
- Server message cap: `512 KiB`; payload `<= 256 KiB`.
- Metadata: `authorization: Bearer <tenant api key with ingest scope>`; admin tokens are not accepted by gRPC (`PermissionDenied`). Suspended tenant -> `PermissionDenied`; invalid/missing credentials -> `Unauthenticated`.
- Request: `idempotency_key`, `event_type`, `payload_json` bytes. Validation mirrors HTTP (`InvalidArgument`, `ResourceExhausted` for oversize); persistence failure returns `Unavailable`.
- Response: `event_id`, `idempotency_key`, `status`, `deduplicated`, `created_at` (RFC 3339).
- Tracing uses `otelgrpc` server handler and persists `telemetry.InjectTraceparent(ctx)` from the active server span in the same atomic ingest transaction; no broker call is made in the handler.

## 6. Outgoing Signed Webhook Contract

- **Method:** `POST <endpoint.url>`; redirects are disabled (`http.ErrUseLastResponse`) and treated as non-success.
- **Headers:**
  - `Content-Type: application/json`
  - `User-Agent: RelayGrid-Webhook/1.0`
  - `X-Relay-Event-Id: <event_id>`
  - `X-Relay-Delivery-Id: <delivery_id>`
  - `X-Relay-Event-Type: <event_type>`
  - `X-Relay-Timestamp: <unix_seconds>`
  - `X-Relay-Signature: t=<unix_seconds>,v1=<hex_hmac_sha256>`
  - `traceparent: <w3c_traceparent>`
- **Signature Input:** `HMAC_SHA256(secret, "<unix_seconds>.<raw_body_bytes>")`.
- **Body Envelope:** `{"id":"<event_id>","type":"<event_type>","created_at":"<rfc3339>","data":{...}}`.
- **Response handling:** body read capped at `64 KiB`; sanitized snippet stored in `delivery_attempts.response_snippet` (`<= 4 KiB`, ANSI/control stripped, UTF-8-safe). Default dial timeout `5 s`, total request timeout `10 s` (`WEBHOOK_DIAL_TIMEOUT` / `WEBHOOK_REQUEST_TIMEOUT`).

## 7. CLI Contract (`relayctl`)

Environment: `RELAYGRID_URL` (default `http://localhost:8080`; HTTPS required except loopback; no embedded credentials/query/fragment), `RELAYGRID_TOKEN` (bearer key/admin token), `RELAYGRID_SIGNING_SECRET` (default for signature verification).

```text
relayctl tenant create --name acme
relayctl key create --tenant <id> --scope ingest
relayctl endpoint create [--tenant <id>] --url https://... --events order.paid,order.* \
  [--rps 50] [--concurrency 10] [--max-attempts 5]
relayctl event publish --type order.paid --key ord-901 --data '{"order_id":"ord_901"}'
relayctl dlq list [--endpoint <id>] [--event-type order.paid] [--limit 50]
relayctl dlq replay [--delivery <id>] [--endpoint <id>] [--event-type order.paid] [--limit 100]
relayctl verify-signature [--secret-file <path|-> | --secret-stdin | --secret <whsec_...>] \
  --header "t=...,v1=..." --body-file payload.json [--max-skew 5m]
```

- `verify-signature` accepts exactly one explicit secret source (`--secret`, `--secret-file`, `--secret-stdin`) or falls back to `RELAYGRID_SIGNING_SECRET`. File/stdin secrets are capped at `8192` bytes.
- Output and errors redact `RELAYGRID_TOKEN`, `RELAYGRID_SIGNING_SECRET`, and the resolved signing secret.

## 8. Runtime Configuration & Health Rules

- Config is parsed fail-closed by `config.Parse` for both API and worker; see [README.md](../README.md) for the environment table and [SECURITY.md](SECURITY.md) for secret-validation rules.
- PostgreSQL pools enforce `5 s` connect, `10 s` statement, `5 s` lock, and `15 s` idle-in-transaction timeouts via `config.NewPGXPoolConfig`.
- API shuts down by closing SSE subscribers, draining HTTP up to `10 s`, stopping the Redis stream listener, and stopping gRPC (`10 s` grace then forced stop). Worker stops fetching, NAKs unstarted messages, drains in-flight handlers under a detached `12 s` bounded context, joins loops within `30 s`, and exits nonzero if grace is exceeded or a loop fails.
