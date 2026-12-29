# Product Specification: RelayGrid

## 1. Vision & Problem Statement

Modern backend services must reliably emit domain events to internal consumers and external customer webhooks. Doing database writes and broker publishes separately risks dual-write inconsistency; calling webhooks synchronously exhausts API request threads during downstream outages; in-memory rate limiters break once services scale horizontally; and operators lack live visibility into in-flight retries, circuit trips, and distributed traces.

**RelayGrid** solves this as a standalone, multi-tenant **Transactional Outbox Relay & Reliable Webhook Delivery Engine**:

- **Producers** publish events via HTTP or gRPC with strict idempotency.
- **RelayGrid** persists events and outbox rows atomically in PostgreSQL, relays them to NATS JetStream, and fans out signed webhooks across replicated Go workers with Redis-coordinated rate limits, concurrency leases, and circuit breakers.
- **Operators** inspect live deliveries over SSE, trace requests end-to-end in Jaeger, and replay dead-lettered events safely with tenant-scoped controls.

## 2. Target Users

1. **Backend / Platform Engineers:** Publish domain events with guaranteed durability, tenant isolation, and replayable failure handling.
2. **External Webhook Consumers:** Receive `HMAC-SHA256` signed, timestamped, rate-bounded HTTP POST deliveries.
3. **On-Call Operators:** Monitor live delivery state, inspect endpoint circuit health, trace latency bottlenecks, and redrive DLQ failures.

## 3. Scope Boundaries

### MVP (In-Scope)
- Multi-tenant API keys (`ingest`, `manage`, `read`), keyed hashing, revocation/suspension checks, admin token, and encrypted endpoint signing secrets.
- SSRF-hardened webhook endpoint management (`url`, `event_types[]`, `status`, `max_rps`, `max_concurrency`, `max_attempts`) with registration-time resolution checks and dial-time enforcement.
- Atomic HTTP (`POST /v1/events`) and gRPC (`IngestService/PublishEvent`) ingestion with `(tenant_id, idempotency_key)` deduplication and `pg_notify`.
- `LISTEN/NOTIFY` + 250 ms fallback poll Outbox Relay with claim leases, per-publish timeouts, `Nats-Msg-Id`, and conditional progress persistence -> NATS JetStream.
- Replicated worker pool (`>= 2` replicas) with lease-fenced delivery claims, `HMAC-SHA256` signing, Redis Lua distributed rate limiting/circuit breaking with generation fencing, cluster-wide concurrency leases, jittered exponential backoff, PostgreSQL DLQ, and targeted replay.
- Single & filtered batch DLQ replay (`POST /v1/dlq/replay`) with tenant scoping, retry-budget reset, and replay-epoch fencing.
- Real-time SSE stream (`GET /v1/stream/deliveries`) with per-credential/global limits, embedded React/TypeScript Operator Console, and Compose Chaos Mock Sink with authenticated control endpoints.
- End-to-end W3C `traceparent` tracing (Jaeger) across ingest, outbox, broker publish, worker, and webhook HTTP, role-scoped Prometheus metrics/alerts, `relayctl` CLI, `healthcheck` probe, hardened containers, and CI security/load verification.

### Explicit Non-Goals (Post-MVP)
- Strict global cross-tenant FIFO ordering (MVP uses per-endpoint parallel dispatch bounded by cluster-wide `max_concurrency`).
- Custom user-defined Lua/Wasm payload transformation scripts.
- Multi-region active-active replication or custom Raft clustering.
- Billing/metering UI, enterprise OIDC SSO, or per-tenant mTLS client certificate rotation.

## 4. Functional Requirements

| ID | Capability | Summary |
|---|---|---|
| `FR-01` | Tenant & Key Management | Admin-only tenant and scoped API key lifecycle (`ingest`, `manage`, `read`). Return plaintext keys once; store only `HMAC-SHA256(RELAY_KEY_PEPPER, raw_key)`. Enforce tenant suspension and isolation on every operation. |
| `FR-02` | Endpoint Lifecycle & SSRF Guard | Create/update/pause/resume endpoints with validated URLs and event patterns. Reject credentials/unsafe schemes and block private, loopback, link-local, CGNAT, metadata, multicast, reserved, IPv6 transition/documentation, and IPv4-mapped special ranges at registration (including DNS resolution) and again in `net.Dialer.Control` at dial time. `ALLOW_PRIVATE_SINKS` is development/test-only. |
| `FR-03` | Idempotent Event Ingestion | Accept `event_type`, JSON `payload` (`<= 256 KiB`), and `Idempotency-Key` (`1..128` safe chars); concurrent duplicates create one event/outbox row and return original `event_id` with `deduplicated: true` (`202` first, `200` duplicate). Persist the active server span's W3C `traceparent`. |
| `FR-04` | Atomic Outbox Persistence | Write `events` + `outbox_records` + `pg_notify('outbox_events', ...)` in one PostgreSQL ACID transaction; zero broker calls on the API request path. Bound DB connect/statement/lock/idle-transaction timeouts. |
| `FR-05` | Outbox-to-Broker Relay | Wake on `NOTIFY` or 250 ms tick; claim unpublished rows with short leases and a claim token (`FOR UPDATE SKIP LOCKED`), publish outside the claim transaction with a bounded timeout and `Nats-Msg-Id = outbox_id`, emit a broker span extending the persisted trace, conditionally mark published by claim token, and retry failures with incremental backoff while preserving partial progress. Expired claims are reclaimable. |
| `FR-06` | Fan-Out & Signed Dispatch | Match active tenant endpoints (exact, `*`, or trailing wildcard `prefix.*`). Enforce `max_concurrency` through a cluster-wide Redis lease semaphore (owner token + expiring score; local fallback when Redis is down). Sign `t=<unix>,v1=HMAC_SHA256(secret, "<t>.<body>")`, POST with configurable dial/total timeouts (defaults 5 s / 10 s), no redirects, no proxy bypass, and capped/sanitized response snippets. |
| `FR-07` | Distributed Rate Limits & Circuit Breakers | Atomic Redis Lua token bucket (`rate:ep:<id>`) and generation-fenced circuit state (`cb:ep:<id>`). 5 consecutive `5xx`/timeout/network failures in 60 s -> `OPEN` for 30 s -> one leased `HALF_OPEN` probe; stale pre-transition outcomes cannot alter newer state; reachable non-failures (including 429/non-retryable 4xx) settle probes; local fallback mirrors the state machine with conservative caps. |
| `FR-08` | Retries & DLQ | Claim deliveries atomically with `replay_epoch` + claim token/lease, persist all transitions before JetStream ACK, and fence writes by epoch/token/unexpired lease. Retry `408`/`429`/`5xx`/network errors with `Retry-After` or exponential backoff + full jitter; non-retryable responses, SSRF blocks, or exhausted `max_attempts` -> `DLQ`; immutable `delivery_attempts` with unique `(delivery_id, attempt_number)`. Reject/terminate mismatched envelopes and cross-tenant targets; defer paused targets; ACK deleted targets. |
| `FR-09` | DLQ Inspection & Redrive | Filterable delivery/DLQ listing (`tenant_id`, `endpoint_id`, `event_type`, `status`, `time_range`, keyset cursor, validated `limit 1..200`) and single/filtered batch replay (`POST /v1/dlq/replay`). Replay atomically selects `DLQ` rows for `ACTIVE` endpoints, resets retry budget/state to `PENDING`, increments `replay_epoch`, writes targeted outbox rows, and notifies the relay. Tenant keys are forced to their own tenant; admin bulk replay requires `tenant_id` unless a single `delivery_id` is given. |
| `FR-10` | Real-Time SSE Stream | Workers publish transition events to Redis Pub/Sub; API nodes stream tenant/endpoint-filtered `delivery_update` frames via `GET /v1/stream/deliveries` with 15 s heartbeats, global cap (256), per-credential cap (8), and hub shutdown close. |
| `FR-11` | Operator Console UI | Embedded React SPA uses `/v1/me` and `/v1/config` to render role-appropriate KPIs, endpoints/circuit state, live SSE delivery tail, attempt/trace inspection with configured Jaeger base URL, DLQ replay, and mock-sink chaos controls only when admin + control URL are enabled. Tenant keys skip admin-only tenant APIs and scope replay to their tenant. |
| `FR-12` | `relayctl` CLI | CLI for tenant/endpoint/key setup, publishing events, listing/replaying DLQ items, and verifying webhook signatures locally. Enforce HTTPS for non-loopback API URLs, reject embedded URL credentials/query/fragment, support `--secret-file`/`--secret-stdin`/env/`--secret`, and redact tokens/secrets from output/errors. |

### Non-Functional & Operational Requirements

- **Secret hygiene:** Never log or store plaintext API keys or webhook signing secrets; keys are keyed hashes, webhook secrets are AES-256-GCM encrypted at rest, and mock-sink control compares SHA-256 digests in constant time.
- **Fail-closed configuration and migrations:** Reject missing/placeholder/known-default secrets and unsafe production flags; apply SQL migrations under a PostgreSQL advisory lock with SHA-256 checksums, failing closed on checksum mismatch.
- **API hardening:** Non-SSE `/v1` routes have bounded per-route timeouts (RFC 9457 `504`) and per-credential/IP ingress rate limits (`429` + `Retry-After`); unknown API routes/methods return RFC 9457 problems; static assets are immutable; API responses are `no-store`.
- **Observability & operations:** Role-scoped Prometheus metrics, structured access logs with `trace_id`, `/healthz`/`/readyz` checks, Prometheus alert rules, distroless non-root images with an HTTP healthcheck binary, and CI gates for generated drift, race tests/coverage, lint/vuln scanning, Compose config, E2E, and container scans.

## 5. Core End-to-End Flows

1. **Happy Path:** Producer sends `POST /v1/events` (`Idempotency-Key: ord-901`) -> API starts an ingest span, commits `events` + `outbox_records` + `NOTIFY`, and returns `202` -> Relay claims with a lease token, publishes to JetStream with `Nats-Msg-Id` and trace context (creating a broker span), then marks published conditionally -> Worker claims the delivery (`replay_epoch` + token/lease), checks concurrency lease, circuit, and token bucket, signs the payload, POSTs to the sink, receives `200 OK`, commits `DELIVERED` + attempt row, ACKs the message, and publishes transition to Redis Pub/Sub -> Console UI updates live via authenticated SSE.
2. **Outage, Circuit Break & Replay:** Mock Sink toggled to `503` -> consecutive failures trip the generation-fenced Redis circuit breaker to `OPEN` across workers -> remaining deliveries defer cleanly without hammering the sink; exhausted items enter `DLQ` -> Mock Sink restored to `200` -> Operator replays DLQ (tenant-scoped) -> replay resets budget/state, increments `replay_epoch`, writes targeted outbox rows -> redriven deliveries drain to `DELIVERED`.
3. **Crash Recovery & Graceful Drain:** Worker-1 claims a delivery and is killed mid-flight before ACK -> JetStream `AckWait` (15 s) redelivers and the DB delivery claim lease expires -> Worker-2 reclaims the delivery, fences stale writes by epoch/token/lease, dispatches cleanly with a unique attempt number, and ACKs with zero lost events. On `SIGTERM`, worker stops new fetches, drains in-flight handlers under a detached bounded context (12 s), and reports an error if the grace period is exceeded; API closes SSE subscribers before draining HTTP and gRPC.
