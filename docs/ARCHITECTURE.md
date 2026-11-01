# Architecture: RelayGrid

## 1. Locked-In Architectural Decisions

| Area | Selected Choice | Rejected Alternative(s) | Rationale |
|---|---|---|---|
| **Language** | Go 1.24+ (`chi`, `pgx/v5`, `sqlc`, `nats.go`, `go-redis/v9`, `grpc`) | Java/Spring, .NET, Python | Single static binaries, lightweight goroutine/context cancellation for worker pools, fills compiled systems gap in portfolio without heavy ORM abstraction. |
| **Message Broker** | NATS JetStream | Kafka, Redis Streams | ~20 MB container, native `Nats-Msg-Id` deduplication and per-message `NakWithDelay`, pull-consumer `AckWait` redelivery without custom Redis `XPENDING`/`XAUTOCLAIM` recovery loops or KRaft JVM overhead. Abstracted behind `internal/broker`. |
| **Outbox Wakeup** | `LISTEN/NOTIFY` + 250 ms fallback poll (`FOR UPDATE SKIP LOCKED`) | Fixed poll only, Debezium CDC | Sub-20 ms wakeup latency under load, near-zero idle DB CPU, automatic self-healing if a `NOTIFY` drops during connection reset, no Kafka/Debezium stack required. |
| **Delivery Ordering** | Per-endpoint parallel dispatch capped by `max_concurrency` | Strict per-tenant FIFO | Prevents one slow/failing webhook endpoint from head-of-line blocking other endpoints or tenants. |
| **Console Packaging** | Vite + React 19 + TS built into `web/dist` and served via Go `embed.FS` | Standalone Next.js runtime container | Eliminates an extra Node production container and CORS surface while preserving TypeScript/Vitest/Playwright dev/test workflows in `web/`. |

## 2. System Topology

```text
                         +-------------------------------+
                         |   Operator Console (React)    |
                         |  Live Tail | DLQ | Endpoints  |
                         +---------------+---------------+
                                         | HTTP + SSE (/v1/stream/deliveries)
                                         v
+----------------+ HTTP/gRPC +---------------------------+       +------------------+
| Producer Apps  +---------->|  RelayGrid API (Go)       |<----->| Redis 7          |
| (or k6 / CLI)  |           |  - Auth & Idempotency     |       | - Token Buckets  |
+----------------+           |  - SSRF Dialer Guard      |       | - Circuit State  |
                             |  - SSE Hub (Pub/Sub Sub)  |       | - Live Pub/Sub   |
                             +-------------+-------------+       +--------+---------+
                                           | ACID Tx + NOTIFY             ^
                                           v                              |
                             +---------------------------+                |
                             |  PostgreSQL 17            |                |
                             |  - tenants, endpoints     |                |
                             |  - events, outbox_records |                |
                             |  - deliveries, attempts   |                |
                             +-------------+-------------+                |
                                           | LISTEN + SKIP LOCKED         |
                                           v                              |
                             +---------------------------+                |
                             |  Outbox Relay (Go)        |                |
                             |  - Batch claim & publish  |                |
                             +-------------+-------------+                |
                                           | Nats-Msg-Id + traceparent    |
                                           v                              |
                             +---------------------------+                |
                             |  NATS JetStream           |                |
                             |  - Durable Stream & ACKs  |                |
                             +-------------+-------------+                |
                                           | Queue Group Pull             |
                                           v                              |
                             +---------------------------+                |
                             |  Worker Pool (2+ Go pods) +----------------+
                             |  - Rate & Circuit checks  |
                             |  - HMAC-SHA256 Signer     |
                             |  - Backoff / DLQ writer   |
                             +------+--------------+-----+
                                    |              | OTLP Traces/Metrics
                    HTTPS POST      v              v
                  +-----------------+--+   +-------+------------------+
                  | Subscriber Sinks   |   | OTel Collector ->        |
                  | (+ Compose Chaos   |   | Prometheus + Jaeger      |
                  |   Mock Sink)       |   +--------------------------+
                  +--------------------+
```

## 3. Component Responsibilities

- **`cmd/relay-api`:** HTTP REST + gRPC ingestion server, tenant/endpoint/DLQ control plane, Redis Pub/Sub -> SSE fan-out hub, Prometheus `/metrics`, `/healthz`, `/readyz`, and embedded static Operator Console (`/`).
- **`cmd/relay-worker` (and/or `relay-outbox`):**
  - **Outbox Relay Loop:** Connects with `pgx` listener (`LISTEN outbox_events`) + 250 ms ticker, claims batches of unpublished `outbox_records` via `FOR UPDATE SKIP LOCKED`, publishes to JetStream (`events.<tenant_id>.<event_type>`) carrying `Nats-Msg-Id` and W3C `traceparent`, and stamps `published_at`.
  - **Dispatcher Pool:** Pulls from durable JetStream consumer, resolves active matching endpoints, enforces per-endpoint concurrency semaphores (`max_concurrency`), checks Redis token bucket & circuit breaker, signs payload, dispatches HTTPS POST, records `deliveries` + `delivery_attempts`, schedules `NakWithDelay` or writes `DLQ`, and emits live updates to Redis Pub/Sub.
- **`cmd/relayctl`:** Operator/developer CLI for tenant provisioning, endpoint registration, event publishing, DLQ list/replay, and offline HMAC signature verification.
- **`cmd/mock-sink`:** Local Compose chaos webhook receiver supporting runtime mode toggles (`200 OK`, `503 Failing`, `429 Rate Limited`, `Slow Tarpit`), HMAC signature verification badge display, and received payload inspection.

## 4. Failure Scenarios & Graceful Degradation

1. **NATS JetStream unavailable:** `POST /v1/events` continues committing to PostgreSQL (`outbox_records` buffers durably). Outbox Relay backs off exponentially and automatically drains the backlog when JetStream recovers.
2. **Redis unavailable:** Workers do not crash or allow unbounded outbound floods. They fall back to a conservative in-process token bucket (`max(1, max_rps / expected_workers)`, capped at `5 rps`), treat circuit breakers as fail-safe local counters, set `relaygrid_redis_degraded=1`, and report `DEGRADED` on `/readyz`.
3. **PostgreSQL unavailable:** `/healthz` returns `200` (process alive), `/readyz` returns `503`, and `POST /v1/events` fails fast with `503 Service Unavailable` + `Retry-After: 5`.
4. **Slow or malicious webhook sink:** Enforced 5 s TCP dial / 10 s total request timeout, redirects disabled, response body capped at `64 KiB` (`4 KiB` snippet stored), and circuit breaker trips `OPEN` to protect healthy tenants.
5. **Graceful shutdown (`SIGTERM`):** `relay-api` drains active HTTP/gRPC requests (10 s grace). `relay-worker` stops pulling new JetStream messages, waits up to 12 s for in-flight webhook dispatches to finish and ACK/NAK cleanly, flushes OTel spans, and exits `0`.

## 5. Target Repository Layout

```text
RelayGrid/
├── .github/workflows/ci.yml
├── AGENTS.md
├── Makefile
├── README.md
├── compose.yaml
├── Dockerfile
├── go.mod / go.sum
├── proto/relay/v1/ingest.proto
├── migrations/                     # 0001_init.up.sql, ...
├── sqlc.yaml
├── internal/
│   ├── auth/                       # API key hashing, scopes, admin auth
│   ├── broker/                     # JetStream stream/consumer, W3C trace carrier
│   ├── circuit/                    # Redis Lua token bucket & circuit breaker
│   ├── crypto/                     # AES-256-GCM vault, HMAC-SHA256 signer
│   ├── db/                         # queries/*.sql + sqlc generated Go code
│   ├── dlq/                        # DLQ queries & atomic redrive service
│   ├── ingest/                     # Idempotency, validation, atomic tx + NOTIFY
│   ├── outbox/                     # LISTEN/NOTIFY + SKIP LOCKED batch publisher
│   ├── ssrf/                       # URL validation & net.Dialer IP-block guard
│   ├── stream/                     # Redis Pub/Sub -> SSE fan-out hub
│   └── telemetry/                  # OTel tracer/meter + Prometheus registry
├── cmd/
│   ├── relay-api/main.go
│   ├── relay-worker/main.go
│   ├── relayctl/main.go
│   └── mock-sink/main.go
├── web/                            # React 19 + TS + Vite + Tailwind + Playwright
├── tests/
│   ├── integration/                # testcontainers-go suites
│   └── load/k6-ingest-dispatch.js
└── docs/
    ├── README.md
    ├── PRODUCT.md
    ├── ARCHITECTURE.md
    ├── DATA_AND_API.md
    ├── SECURITY.md
    ├── IMPLEMENTATION_PLAN.md
    └── VERIFICATION.md
```
