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
