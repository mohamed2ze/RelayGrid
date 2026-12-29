# Architecture: RelayGrid

## 1. Locked-In Architectural Decisions

| Area | Selected Choice | Rejected Alternative(s) | Rationale |
|---|---|---|---|
| **Language** | Go 1.26 (`go 1.26.0`; `chi`, `pgx/v5`, `sqlc`, `nats.go`, `go-redis/v9`, `grpc`) | Java/Spring, .NET, Python | Single static binaries, lightweight goroutine/context cancellation for worker pools, fills compiled systems gap in portfolio without heavy ORM abstraction. |
| **Message Broker** | NATS JetStream | Kafka, Redis Streams | ~20 MB container, native `Nats-Msg-Id` deduplication and per-message `NakWithDelay`, pull-consumer `AckWait` redelivery without custom Redis `XPENDING`/`XAUTOCLAIM` recovery loops or KRaft JVM overhead. Abstracted behind `internal/broker`. |
| **Outbox Wakeup & Claims** | `LISTEN/NOTIFY` + 250 ms fallback poll; leased `FOR UPDATE SKIP LOCKED` claims in a short tx, publish outside the tx | Fixed poll only, Debezium CDC, long-held row locks during publish | Sub-20 ms wakeup latency under load, near-zero idle DB CPU, automatic self-healing if a `NOTIFY` drops or Relay crashes (lease expiry), and no broker calls in API handlers. |
| **Delivery Ordering & Concurrency** | Per-endpoint parallel dispatch bounded by cluster-wide Redis concurrency lease (`max_concurrency`), with local fallback | Strict per-tenant FIFO, per-process semaphores only | Prevents one slow/failing endpoint from head-of-line blocking others; cluster-wide bound remains truthful across replicas while degrading safely if Redis is down. |
| **State Coordination** | PostgreSQL is authoritative; Redis holds rate buckets, generation-fenced circuit state, concurrency leases, and Pub/Sub | In-memory-only coordination, Redis as source of truth | Survives process crashes without losing delivery state; Redis outages degrade to conservative local caps instead of stopping dispatch. |
| **Schema Evolution** | Immutable numbered SQL migrations; runner uses PostgreSQL session advisory lock (`0x72656c6179677264`) + SHA-256 checksums in `schema_migrations`; one tx per migration | Auto-migrate on every instance without locking, mutable applied files | Serializes concurrent API startups, preserves applied SQL immutability, fails closed on checksum mismatch, and backfills legacy checksum-NULL rows once. |
| **Console Packaging** | Vite + React 19 + TS built into `web/dist` and served via Go `embed.FS` | Standalone Next.js runtime container | Eliminates an extra Node production container and CORS surface while preserving TypeScript/Vitest/Playwright dev/test workflows in `web/`. |

## 2. System Topology

```text
                         +-------------------------------+
                         |   Operator Console (React)    |
                         | Live SSE | DLQ | Endpoints    |
                         +---------------+---------------+
                                         | HTTP + SSE /v1/stream/deliveries
                                         v
+----------------+ HTTP/gRPC +---------------------------+       +------------------+
| Producer Apps  +---------->|  RelayGrid API (Go)       |<----->| Redis 7          |
| (or k6 / CLI)  |           |  - Fail-closed config     |       | - rate:ep:*      |
+----------------+           |  - Auth / rate / timeouts |       | - cb:ep:*        |
                             |  - Migration runner       |       | - conc:ep:*      |
                             |  - SSRF registration guard|       | - live Pub/Sub   |
                             |  - SSE Hub (caps + close) |       +--------+---------+
                             |  - Role-scoped /metrics   |                ^
                             +-------------+-------------+                |
                                           | ACID tx + NOTIFY             |
                                           v                              |
                             +---------------------------+                |
                             |  PostgreSQL 17            |                |
                             |  - events + outbox (lease)|                |
                             |  - deliveries (epoch/lease|                |
                             |  - attempts (unique num)  |                |
                             +------+--------------+-----+                |
                                    | LISTEN +     | claims/leases         |
                                    | SKIP LOCKED  v                       |
                             +---------------------------+                |
                             |  Relay Loop (worker proc) |                |
                             |  - claim token/lease      |                |
                             |  - publish outside lock   |                |
                             +-------------+-------------+                |
                                           | Nats-Msg-Id + traceparent    |
                                           | (broker.PublishOutbox span)  |
                                           v                              |
                             +---------------------------+                |
                             |  NATS JetStream           |                |
                             |  - Durable stream/consumer|                |
                             +-------------+-------------+                |
                                           | Pull + AckWait redelivery    |
                                           v                              |
                             +---------------------------+                |
                             | Dispatch Loop (worker proc)|----------------+
                             |  - claim/epoch fencing    |
                             |  - circuit generation     |
                             |  - concurrency lease      |
                             |  - HMAC signer/backoff    |
                             |  - persist before ACK     |
                             +------+--------------+-----+
                                    |              | OTLP traces
                      HTTPS POST    v              v
                  +-----------------+--+   +-------+------------------------+
                  | Subscriber Sinks   |   | OTel Collector -> Jaeger       |
                  | (+ authenticated   |   | Prometheus scrapes API/worker  |
                  |   Compose mock)    |   | + deploy/alerts.yml rules      |
                  +--------------------+   +--------------------------------+
```

## 3. Component Responsibilities

- **`cmd/relay-api`:**
  - Loads fail-closed config, initializes OTel tracing, role-scoped Prometheus metrics (`relay-api`), AES-256-GCM vault, key hasher, and a pgx pool with bounded connect/statement/lock/idle-in-transaction timeouts (`5s`/`10s`/`5s`/`15s`).
  - Applies SQL migrations under the advisory lock/checksum runner before serving traffic; connects NATS best-effort (API remains available for durable outbox ingestion if NATS is down).
  - Serves HTTP REST + gRPC ingestion, tenant/endpoint/DLQ/stats/me/config/chaos routes, SSE hub, role `/metrics`, `/healthz`, `/readyz`, and embedded SPA assets. All non-SSE `/v1` routes get per-route timeouts, structured access logs with `trace_id`, panic recovery, security headers, optional CORS, and per-credential/IP ingress rate limiting.
  - On shutdown: closes SSE subscribers first, drains HTTP for up to 10 s, stops the Redis stream listener, and gracefully stops gRPC (10 s then forced stop).
- **`cmd/relay-worker`:**
  - Loads config, initializes tracing, role-scoped metrics (`relay-worker`), vault, pgx pool, Redis coordinator/publisher, and connects NATS with bounded retry before starting loops.
  - **Relay loop:** `LISTEN outbox_events` + fallback poll, lease claims outbox rows, publishes each envelope with a per-publish timeout and `Nats-Msg-Id`, and persists published/failed/released outcomes using the claim token. Publish failures record `publish_attempts`, `last_publish_error`, and exponential next-attempt delay.
  - **Dispatch loop:** Pulls from the durable JetStream consumer, validates event/envelope ownership, claims deliveries with `replay_epoch` + token/lease, enforces cluster-wide endpoint concurrency + token bucket + generation-fenced circuit, signs and sends webhook POSTs, persists state transitions/attempts atomically before ACK/NAK, and emits Redis stream updates.
  - Exposes `/metrics`, `/healthz`, and `/readyz` (Postgres, NATS, loop health, Redis degradation detail). Supervises both loops, joins them on shutdown, and exits nonzero on loop error, grace overrun, or metrics-server failure.
- **`cmd/relayctl`:** Operator/developer CLI for tenant/key/endpoint setup, event publishing, DLQ list/replay, and offline HMAC signature verification. Enforces HTTPS except loopback, rejects URL credentials/query/fragment, supports secret-file/stdin/env input, and redacts tokens/secrets from output/errors.
- **`cmd/mock-sink`:** Local Compose chaos webhook receiver supporting modes `200`, `503`, `429`, `410`, and `slow` (delay `<= 15s`), bounded event history (200), HMAC verification badges, and trace propagation. `/webhook` and `/healthz` are open; `/control/*` requires a bearer token compared via constant-time SHA-256 digest (empty token disables control endpoints with `404`).
- **`cmd/healthcheck`:** Stdlib-only HTTP(S) probe for distroless containers; supports `--url`/`HEALTHCHECK_URL`, rejects redirects and non-2xx responses, and defaults to a 3 s timeout.
- **`internal/*` supporting packages:** auth, crypto, ingest, control, ssrf, outbox, broker, dispatch, circuit/concurrency, dlq, stream, migrate, telemetry, config, and sqlc-generated `db`.

## 4. Reliability, Concurrency & Data Invariants

- **Outbox claim fencing:** Claim updates set `claimed_at`, `claimed_until`, and a new UUIDv7 `claim_token`. Publish happens outside the claim transaction with a 5 s default timeout. Published rows are marked only where `claim_token` matches and `published_at IS NULL`; failures increment `publish_attempts` and set backoff (`500ms` doubling, max `30s`); unprocessed rows are released. Expired leases are reclaimable by another relay. Already-published rows persist progress using a detached bounded context so shutdown does not force lease-expiry replay.
- **Delivery claim/epoch fencing:** `ClaimDeliveryForDispatch` atomically grabs due, unclaimed `PENDING`/`RETRY_SCHEDULED` deliveries. Every state write checks status is non-terminal, `replay_epoch` matches, `claim_token` matches, and `claimed_until > now()`. DLQ replay increments `replay_epoch`, resets `attempt_count`/error/next-attempt/claims, and inserts targeted outbox rows for `ACTIVE` endpoints only. All webhook state transitions and attempt inserts commit before JetStream ACK; persistence errors NAK with delay and never silently ACK. Unique `(delivery_id, attempt_number)` prevents duplicate audit attempts under redelivery.
- **Circuit generation fencing:** Redis circuit state tracks `generation`, `probe_generation`, `probe_in_flight`, and probe lease. `cbAllow` issues admissions with generation tokens; CLOSED admissions and only the active HALF_OPEN probe may reset/close the circuit, and pre-OPEN stale outcomes are ignored. OPEN failures never extend cooldown. Probe shutdown releases its slot without changing state. Local fallback mirrors the same generation logic.
- **Rate limiting & concurrency leases:**
  - API ingress limiter is an in-memory per-credential/IP token bucket (Authorization hash, IP fallback) defaulting to `2000` RPS / `4000` burst (`429 RATE_LIMITED` + `Retry-After`). This is separate from endpoint dispatch limits.
  - Endpoint token bucket (`rate:ep:<id>`) refills atomically in Redis; local fallback permits `max(1, max_rps / expected_workers)` capped at `5 rps`.
  - Endpoint concurrency (`conc:ep:<id>`) is a Redis sorted set of owner tokens scored by lease expiry; acquisition atomically prunes expired entries and adds the owner, release removes only the matching owner token. Local fallback is a resizable owner-tracked semaphore capped at 4096 endpoints with idle eviction. A global per-worker dispatch semaphore (`WORKER_CONCURRENCY`) remains in force as an additional bound.
- **SSRF & outbound HTTP:** Registration validates URL syntax, scheme, userinfo/fragment, hostname suffixes (`localhost`, `.localhost`, `.local`, `.internal`), literal blocked IPs, and (when private sinks are disabled) all DNS answers. The hardened HTTP client disables proxies and redirects, sets dial/response/request timeouts, reads at most 64 KiB, and sanitizes snippets to `<= 4 KiB`. `net.Dialer.Control` re-validates the resolved IP immediately before connect (DNS-rebinding safe).
- **Tracing chain:** Ingest persists the active server span's W3C `traceparent` (not a raw client header). Relay extracts it, `broker.PublishOutbox` extends the trace with an explicit producer span, worker extracts it for `worker.HandleMessage`/`worker.DispatchHTTP`, and outbound headers propagate it to mock-sink. Error responses and structured access logs include `trace_id` when valid.

## 5. Failure Scenarios & Graceful Degradation

1. **NATS JetStream unavailable:** API remains able to accept events into PostgreSQL durable outbox; API `/readyz` reports `nats: unavailable`/`degraded` and overall `degraded` (HTTP 200 when Postgres is healthy). Worker startup retries NATS with exponential backoff up to 10 s; once running, publish/fetch failures back off and leases/`AckWait` allow recovery without data loss.
2. **Redis unavailable:** Coordinator switches to conservative local token bucket, generation-fenced local circuit, and local owner-tracked concurrency semaphore; `relaygrid_redis_degraded=1`; API/worker `/readyz` report Redis `degraded` (HTTP 200 while core dependencies/loops are healthy). SSE Pub/Sub listener reconnects with bounded backoff; stream publish failures are logged/debug and deliveries continue.
3. **PostgreSQL unavailable:** `/healthz` still returns `200` (process liveness); API `/readyz` returns `503` with `postgres: down`; event ingest fails with `503 STORAGE_UNAVAILABLE` + `Retry-After: 5`; worker `/readyz` returns `503`; worker does not ACK messages whose state cannot persist (NAKs with delay); relay loops back off.
4. **Slow or malicious webhook sink:** Default 5 s dial / 10 s total timeout, no redirects, no proxy inheritance, response read/snippet caps, dial-time SSRF blocking, concurrency lease and circuit breaker protection. Automatic redirects are treated as non-success (DLQ path), not followed.
5. **Worker crash or shutdown:** Crashed workers' delivery/outbox claims expire by lease and JetStream messages redeliver after `AckWait` (15 s); epoch/token/unique indexes reject stale or duplicate writes. On `SIGTERM`, worker stops fetching, NAKs unstarted messages, drains in-flight handlers under a detached context bounded by 12 s, releases unsettled probe/concurrency tokens, and reports an error if the grace period is exceeded.
6. **Configuration or migration failure:** Startup fails closed on missing/placeholder secrets, unsafe production flags, invalid URLs/numbers, or migration checksum mismatches. Applied migrations are never edited; changes require new sequential migrations.

## 6. Observability, Ops & Repository Layout

**Metrics (role-scoped via `telemetry.NewMetricsFor`):**

| Role | Registered RelayGrid collectors |
|---|---|
| `relay-api` | `relaygrid_ingest_events_total`, `relaygrid_ingest_duration_seconds`, `relaygrid_dlq_replayed_total`, `relaygrid_redis_degraded`, `relaygrid_sse_clients` |
| `relay-worker` | `relaygrid_outbox_published_total`, `relaygrid_outbox_publish_errors_total`, `relaygrid_outbox_unpublished_records`, `relaygrid_dispatch_attempts_total`, `relaygrid_dispatch_duration_seconds`, `relaygrid_circuit_transitions_total`, `relaygrid_redis_degraded` |
| all/other | all of the above (plus Go/process collectors on every registry) |

Prometheus (`deploy/prometheus.yml`) scrapes API on `:8080/metrics` and workers on `:9092/metrics`, and loads `deploy/alerts.yml` with alerts for target down, outbox backlog `> 50`, publish errors, elevated `FAILED_*` dispatch outcomes, circuit transitions to `OPEN`, and Redis degraded state.

**CI/container operations:**
- GitHub workflow pins Actions by SHA and runs web install/typecheck/lint/Vitest/build/audit, `make generate` drift check against `internal/db` + `internal/gen`, `go vet`, `golangci-lint v2.5.0`, race unit + Testcontainers integration tests combining coverage (excluding `internal/db`/`internal/gen`) with an `>= 80%` gate, `govulncheck v1.1.4`, Compose config validation with generated secrets, and Playwright E2E.
- Separate security jobs run Trivy filesystem scan, OSV recursive scan, and build `relay-api`, `relay-worker`, `mock-sink`, `relayctl` images followed by per-image Trivy HIGH/CRITICAL scans.
- Dockerfile builds static Go binaries plus embedded web assets and ships on `gcr.io/distroless/static-debian12:nonroot` with a bundled `/healthcheck`; Compose config uses required-variable expansion for secrets and stop grace periods for API/workers.

```text
RelayGrid/
├── .github/workflows/ci.yml
├── AGENTS.md
├── Makefile
├── README.md
├── compose.yaml / compose.override.yaml
├── Dockerfile
├── deploy/
│   ├── alerts.yml
│   ├── otel-collector.yaml
│   └── prometheus.yml
├── migrations/                     # immutable 0001_init, 0002_replay_and_indexes, 0003_reliability
├── proto/relay/v1/ingest.proto
├── sqlc.yaml
├── cmd/
│   ├── healthcheck/main.go
│   ├── mock-sink/main.go
│   ├── relay-api/main.go
│   ├── relay-worker/main.go
│   └── relayctl/main.go
├── internal/
│   ├── api/                        # router, middleware, hardening tests
│   ├── auth/                       # bearer auth, scopes, admin token
│   ├── broker/                     # JetStream topology, envelope, broker span
│   ├── circuit/                    # Redis Lua rate/circuit + concurrency leases + local fallback
│   ├── config/                     # fail-closed config + pgx timeout pool config
│   ├── crypto/                     # AES-256-GCM vault, keyed hashing/HMAC, signer
│   ├── db/                         # sqlc generated queries
│   ├── dispatch/                   # lease-fenced worker, retries, DLQ, stream/metrics
│   ├── dlq/                        # keyset listing, replay, tenant-scoped stats
│   ├── eventspec/                  # event/idempotency/pattern validation & limits
│   ├── grpcapi/                    # PublishEvent gRPC service
│   ├── httpx/                      # RFC 9457 problems, strict JSON, headers
│   ├── ingest/                     # idempotent atomic tx + NOTIFY
│   ├── migrate/                    # advisory-lock/checksum migration runner
│   ├── outbox/                     # LISTEN + leased claim/publish relay
│   ├── ssrf/                       # URL/DNS/dial guard + snippet sanitizer
│   ├── stream/                     # Redis Pub/Sub -> capped SSE hub
│   ├── store/                      # auth key lookup adapter
│   └── telemetry/                  # OTel tracing + role-scoped Prometheus metrics
├── web/                            # React 19 + TS + Vite + Vitest + Playwright
├── scripts/                        # demo-seed.sh, demo-burst.sh
├── tests/
│   ├── integration/                # real Postgres/NATS/Redis suites
│   └── load/                       # k6-ingest-dispatch.js, k6-dispatch-chaos.js
└── docs/
    ├── README.md
    ├── PRODUCT.md
    ├── ARCHITECTURE.md
    ├── DATA_AND_API.md
    ├── SECURITY.md
    ├── IMPLEMENTATION_PLAN.md
    └── VERIFICATION.md
```
