# Product Specification: RelayGrid

## 1. Vision & Problem Statement

Modern backend services must reliably emit domain events to internal consumers and external customer webhooks. Doing database writes and broker publishes separately risks dual-write inconsistency; calling webhooks synchronously exhausts API request threads during downstream outages; in-memory rate limiters break once services scale horizontally; and operators lack live visibility into in-flight retries, circuit trips, and distributed traces.

**RelayGrid** solves this as a standalone, multi-tenant **Transactional Outbox Relay & Reliable Webhook Delivery Engine**:

- **Producers** publish events via HTTP or gRPC with strict idempotency.
- **RelayGrid** persists events and outbox rows atomically in PostgreSQL, relays them to NATS JetStream, and fans out signed webhooks across replicated Go workers with Redis-coordinated rate limits and circuit breakers.
- **Operators** inspect live deliveries over SSE, trace requests end-to-end in Jaeger, and replay dead-lettered events safely.

## 2. Target Users

1. **Backend / Platform Engineers:** Publish domain events with guaranteed durability, tenant isolation, and replayable failure handling.
2. **External Webhook Consumers:** Receive `HMAC-SHA256` signed, timestamped, rate-bounded HTTP POST deliveries.
3. **On-Call Operators:** Monitor live delivery state, inspect endpoint circuit health, trace latency bottlenecks, and redrive DLQ failures.

## 3. Scope Boundaries

### MVP (In-Scope)
- Multi-tenant API keys (`ingest`, `manage`, `read`) and encrypted endpoint secrets.
- SSRF-hardened webhook endpoint management (`url`, `event_types[]`, `status`, `max_rps`, `max_concurrency`, `max_attempts`).
- Atomic HTTP (`POST /v1/events`) and gRPC (`IngestService/Publish`) ingestion with `(tenant_id, idempotency_key)` deduplication.
- `LISTEN/NOTIFY` + 250 ms fallback poll Outbox Relay (`FOR UPDATE SKIP LOCKED`) -> NATS JetStream.
- Replicated worker pool (`>= 2` replicas) with `HMAC-SHA256` signing, Redis Lua distributed rate limiting and circuit breaking (`CLOSED -> OPEN -> HALF_OPEN`), jittered exponential backoff, and PostgreSQL DLQ.
- Single & filtered batch DLQ replay (`POST /v1/dlq/replay`).
- Real-time SSE stream (`GET /v1/stream/deliveries`) + embedded React/TypeScript Operator Console + Compose Chaos Mock Sink.
- End-to-end W3C `traceparent` tracing (Jaeger), Prometheus `/metrics`, `relayctl` CLI, and `k6` load + `SIGKILL` chaos verification.

### Explicit Non-Goals (Post-MVP)
- Strict global cross-tenant FIFO ordering (MVP uses per-endpoint parallel dispatch bounded by `max_concurrency`).
- Custom user-defined Lua/Wasm payload transformation scripts.
- Multi-region active-active replication or custom Raft clustering.
- Billing/metering UI, enterprise OIDC SSO, or per-tenant mTLS client certificate rotation.

## 4. Functional Requirements

| ID | Capability | Summary |
|---|---|---|
| `FR-01` | Tenant & Key Management | Provision tenants and scoped API keys (`ingest`, `manage`, `read`); return plaintext key once, store keyed hash only. |
| `FR-02` | Endpoint Lifecycle & SSRF Guard | Create/update/pause/resume endpoints; validate schemes (`http`/`https`), forbid URL credentials, block private/loopback/link-local/CGNAT/metadata IPs at write and dial time. |
| `FR-03` | Idempotent Event Ingestion | Accept `event_type`, JSON `payload` (`<= 256 KiB`), and `Idempotency-Key` (`1..128` chars); duplicates return original `event_id` with `deduplicated: true`. |
| `FR-04` | Atomic Outbox Persistence | Write `events` + `outbox_records` in one ACID Postgres tx and emit `pg_notify('outbox_events', ...)`; zero broker calls on API request path. |
| `FR-05` | Outbox-to-Broker Relay | Wake on `NOTIFY` or 250 ms tick; claim unpublished rows (`FOR UPDATE SKIP LOCKED`); publish to JetStream (`Nats-Msg-Id = outbox_id`, `traceparent`); set `published_at`. |
| `FR-06` | Fan-Out & Signed Dispatch | Match active subscribed endpoints (exact + trailing wildcard e.g. `order.*`), sign `t=<unix>,v1=HMAC_SHA256(secret, "<t>.<body>")`, POST with 5 s dial / 10 s total timeout and no redirects. |
| `FR-07` | Distributed Rate Limits & Circuit Breakers | Atomic Redis Lua token bucket (`rate:ep:<id>`) and circuit state (`cb:ep:<id>`). 5 consecutive `5xx`/timeouts in 60 s -> `OPEN` for 30 s -> 1 `HALF_OPEN` probe. |
| `FR-08` | Retries & DLQ | Retry `408`/`429`/`5xx`/network errors with exponential backoff + full jitter via JetStream `NakWithDelay`; non-retryable `4xx` or exhausted `max_attempts` -> `DLQ`; immutable `delivery_attempts` audit rows. |
| `FR-09` | DLQ Inspection & Redrive | Filterable DLQ listing (`tenant_id`, `endpoint_id`, `event_type`, `time_range`) and single/batch replay (`POST /v1/dlq/replay`). |
| `FR-10` | Real-Time SSE Stream | Workers publish transition events to Redis Pub/Sub; API nodes stream live `delivery_update` frames via SSE `GET /v1/stream/deliveries`. |
| `FR-11` | Operator Console UI | Embedded React SPA showing KPIs, endpoint health & circuit state, live delivery tail, attempt/trace inspection, DLQ replay, and mock-sink chaos controls. |
| `FR-12` | `relayctl` CLI | CLI for tenant/endpoint setup, publishing events, listing/replaying DLQ items, and verifying webhook signatures locally. |

## 5. Core End-to-End Flows

1. **Happy Path:** Producer sends `POST /v1/events` (`Idempotency-Key: ord-901`) -> API commits `events` + `outbox_records` and returns `202` -> `NOTIFY` wakes Relay -> publishes to JetStream with `traceparent` -> Worker checks Redis token bucket + circuit, signs payload, POSTs to sink, receives `200 OK`, writes `delivery_attempts` (`SUCCEEDED`), publishes transition to Redis Pub/Sub -> Console UI updates live via SSE.
2. **Outage, Circuit Break & Replay:** Mock Sink toggled to `503` -> 5 failures trip Redis Circuit Breaker to `OPEN` across all worker replicas -> remaining deliveries defer cleanly without hammering sink; exhausted items enter `DLQ` -> Mock Sink restored to `200` -> Operator clicks **Replay DLQ** -> redriven deliveries drain to `DELIVERED`.
3. **Crash Recovery (`SIGKILL`):** Worker-1 pulls JetStream message and is killed mid-flight before ACK -> JetStream `AckWait` (15 s) expires -> redelivers to Worker-2 -> Worker-2 verifies `deliveries.status != 'DELIVERED'` in Postgres, dispatches cleanly, and ACKs with zero lost events.
