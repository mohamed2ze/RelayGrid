![RelayGrid — Transactional Outbox & Webhook Relay](docs/assets/banner.jpeg)

# RelayGrid

> **Status:** Implemented across Slices 1–6, the reliability/security/operator-console/operations hardening pass, and periodic PostgreSQL retention pruning (`0004_retention_indexes`, `internal/retention`). Verified on 2026-12-29 with `go vet`, `golangci-lint` (0 issues), `go test -race` unit tests (**49.2%** unit-only non-generated coverage), real PostgreSQL 17.5 retention integration test (`testcontainers-go`), full Docker Compose stack boot (`15/15` healthy + `demo-burst` delivered), `grafana/k6` ingestion benchmarks, and live Console + Jaeger screenshots. `govulncheck` still reports standard-library advisories in host Go 1.26.8 fixed in newer Go 1.26 patch releases. See [docs/VERIFICATION.md](docs/VERIFICATION.md) for the full verification matrix.

**RelayGrid** is a standalone, multi-tenant **Transactional Outbox Relay & Reliable Webhook Delivery Engine** built in **Go 1.26** (`go.mod` targets `go 1.26.0`), **PostgreSQL 17**, **NATS JetStream**, **Redis 7**, **OpenTelemetry / Prometheus / Jaeger**, and an embedded **TypeScript + React 19** Operator Console.

## Why This Project Exists

Across this workspace, existing applications prove polyglot monolith design, single-database concurrency, and strict verification ([NexaCart](../NexaCart/docs/OPERATIONS.md), [Emplyo](../Emplyo/README.md), [FulfilDesk](../FulfilDesk/README.md), [icpcpua](../icpcpua/docs/architecture/overview.md), [Adversarial-Resilient](../Adversarial-Resilient/docs/architecture.md), [MediTrack](../MediTrack/README.md), [Shadow-Quest](../Shadow-Quest/README.md)), while explicitly deferring:

1. Transactional outbox & brokered event-driven async processing.
2. Multi-replica distributed rate limiting, circuit breaking, concurrency control, and real-time SSE streaming.
3. Reproducible load/chaos verification (`k6` latency/chaos checks + worker crash recovery + end-to-end OTel traces).
4. Compiled systems/cloud-native infrastructure engineering in **Go**.

`RelayGrid` closes all four gaps as an independent platform without modifying any existing repository.

## Architecture Flow

![RelayGrid architecture flow from API Gateway through PostgreSQL Outbox, Message Broker, Parallel Worker Pool, and External Webhook Sinks](docs/assets/architecture-hero.jpeg)

> A GitHub social preview image is included at [docs/assets/og-card.jpeg](docs/assets/og-card.jpeg) (upload under repository **Settings → General → Social preview**).

## Live Preview & Measured Performance

Captured against the local Docker Compose stack (`relay-api`, 2× `relay-worker`, PostgreSQL 17, NATS JetStream, Redis 7, OTel Collector, Prometheus, Jaeger, and `mock-sink`) on a single-host Docker Desktop VM (3.5 GB RAM):

### Operator Console (Real-Time SSE Tail & Delivery Controls)
![RelayGrid Operator Console showing live SSE stream, KPIs, and deliveries](docs/assets/console-overview.png)

### End-to-End Distributed Trace (Jaeger Waterfall)
![Jaeger trace waterfall spanning relay-api, relay-worker, and mock-sink](docs/assets/jaeger-trace.png)

### Ingestion Benchmark (`grafana/k6`, `tests/load/k6-ingest-dispatch.js`)

| Run | Target Rate | Duration | Achieved Rate | Error Rate | Min | Median | p95 | p99 | Notes |
|---|---|---|---|---|---|---|---|---|---|
| Steady load | `100 RPS` | `15s` | **`100.0 req/s`** (`1,501/1,501` `202`) | `0.00%` | `2.20ms` | `9.58ms` | `24.03ms` | `41.95ms` | `0` dropped iterations while workers drained the prior burst |
| Burst (saturated) | `1,000 RPS` | `20s` | **`337.1 req/s`** (`7,077/7,077` `202`) | `0.00%` | `13.37ms` | `1.11s` | `1.41s` | `1.61s` | Saturated at `400` VUs on the 3.5 GB single-host VM (`12,924` dropped iterations) |

> Numbers reflect `POST /v1/events` inside the `relaygrid_default` Docker network with all 10 stack containers co-located on one laptop VM — not an isolated multi-node benchmark.

## Quick Start (Local Development & Demo)

Prerequisites: Go `1.26+`, Node.js `22+`, `pnpm 12+`, Docker with Compose v2+ (`docker compose`).

```bash
cp .env.example .env
# Replace the placeholders before starting:
#   RELAY_MASTER_KEY, RELAY_KEY_PEPPER -> independent `openssl rand -base64 32` values
#   RELAY_ADMIN_TOKEN                 -> random 24+ character token
make demo-up     # boots Postgres, NATS, Redis, OTel, Prometheus, Jaeger, API, 2x workers, mock-sink + seeds acme-shop
make demo-burst  # publishes 50 order.paid events
```

Configuration fails closed: placeholder, uniform, or known default keys (`RELAY_MASTER_KEY`, `RELAY_KEY_PEPPER`), placeholder `RELAY_ADMIN_TOKEN`, `ALLOW_PRIVATE_SINKS=true` with `RELAY_ENV=production`, and invalid `JAEGER_BASE_URL` values are rejected at startup. Compose requires the three secrets to be supplied via `.env` or the environment (`${VAR:?...}`).

Open the embedded Operator Console at `http://127.0.0.1:8081` (the local `compose.override.yaml` maps Postgres to `127.0.0.1:15432` and API HTTP to `127.0.0.1:8081`; in-network ports remain `8080` and `5432`). Sign in with `RELAY_ADMIN_TOKEN` for admin access or with a scoped `rg_live_...` key for tenant-scoped access. Open Jaeger at `http://127.0.0.1:16686` and Prometheus at `http://127.0.0.1:9095`.

Local Compose also sets a development-only `MOCK_SINK_CONTROL_TOKEN` (`dev-control-token-local-only-change-this` by default). The mock-sink `/control/*` endpoints require that bearer token; the API proxies `/v1/chaos/*` only for admins and only when `MOCK_SINK_CONTROL_URL` is configured (the config parser ignores it in production). The Console hides the Chaos tab unless `/v1/me` reports `chaos_enabled: true`.

### Common Commands

```bash
make generate          # regenerate sqlc DB layer and buf gRPC protobuf stubs
make generated-check   # regenerate and fail if internal/db or internal/gen differs
make build             # build web/dist + bin/{relay-api,relay-worker,relayctl,mock-sink,healthcheck}
make test              # run unit tests with -race and print non-generated statement coverage
make test-race         # run unit tests with -race
make test-integration  # run testcontainers-go suite (requires Docker daemon)
make lint              # go vet, golangci-lint v2.5.0 (incl. gosec), web typecheck & eslint
make vuln              # govulncheck v1.1.4 + pnpm audit --audit-level=high
make docker-build      # build relay-api, relay-worker, mock-sink, relayctl Docker targets
make demo-up           # start Compose stack and seed demo tenant/endpoints
make demo-burst        # publish demo order.paid events
make demo-down         # stop local Compose stack
make verify            # lint + test + vuln + web test/e2e + compose config
```

### Core Environment

| Variable | Purpose / Default |
|---|---|
| `RELAY_ENV` | `development`, `test`, or `production` (default: `production`) |
| `DATABASE_URL` / `NATS_URL` / `REDIS_URL` | PostgreSQL, NATS JetStream, and Redis connection URLs (`NATS_URL` also required for `relay-worker`; Redis degrades to local fallbacks when unavailable) |
| `RELAY_MASTER_KEY` / `RELAY_KEY_PEPPER` | 32-byte standard-base64 secrets; master key encrypts webhook secrets, pepper hashes API keys |
| `RELAY_ADMIN_TOKEN` | Admin bearer token, required for `relay-api`, at least 24 characters |
| `ALLOW_PRIVATE_SINKS` | Allows private/loopback webhook targets for local Compose; forbidden in production |
| `JAEGER_BASE_URL` | Base URL returned by `/v1/config` for Console trace links (default `http://127.0.0.1:16686`) |
| `MOCK_SINK_CONTROL_URL` / `MOCK_SINK_CONTROL_TOKEN` | Development/test-only chaos proxy target and shared bearer token for mock-sink `/control/*` |
| `RATE_LIMIT_RPS` / `RATE_LIMIT_BURST` | API ingress per-credential token bucket (defaults `2000` / `4000`) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_SERVICE_NAME` | OTLP gRPC trace export endpoint and service name |
| `WORKER_ID` / `WORKER_CONCURRENCY` / `EXPECTED_WORKERS` | Worker identity, global in-flight dispatch bound (default `64`), and Redis-degraded fallback divisor (default `2`) |
| `OUTBOX_POLL_INTERVAL_MS` / `OUTBOX_BATCH_SIZE` | Relay fallback poll and claim batch size (defaults `250` ms / `100`) |
| `WEBHOOK_DIAL_TIMEOUT` / `WEBHOOK_REQUEST_TIMEOUT` | Outbound webhook dial and total bounds (defaults `5s` / `10s`) |
| `RETRY_BASE_DELAY` / `RETRY_MAX_DELAY` | Jittered retry backoff bounds (defaults `1s` / `60s`) |
| `CB_FAILURE_THRESHOLD` / `CB_FAILURE_WINDOW` / `CB_COOLDOWN` | Circuit breaker tuning (defaults `5` failures in `60s`, `30s` cooldown) |
| `RETENTION_ENABLED` / `RETENTION_INTERVAL` / `RETENTION_BATCH_SIZE` | Periodic PostgreSQL pruning toggle, interval, and per-batch limit (defaults `true`, `1h`, `1000`) |
| `RETENTION_OUTBOX_MAX_AGE` / `RETENTION_ATTEMPTS_MAX_AGE` / `RETENTION_EVENTS_MAX_AGE` | Retention windows for published outbox rows (`168h`), delivered attempts (`720h`), and completed events (`720h`); unpublished/active/DLQ rows are preserved |
| `NATS_STREAM` / `NATS_CONSUMER` | JetStream stream/durable consumer names (defaults `RELAY_EVENTS` / `relay-workers`) |

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), [docs/DATA_AND_API.md](docs/DATA_AND_API.md), and [docs/SECURITY.md](docs/SECURITY.md) for exact behavior, timeouts, retry rules, and security controls.

## Documentation Index

1. [AGENTS.md](AGENTS.md) — Authority, scope boundaries, non-negotiable rules, and workflow.
2. [docs/README.md](docs/README.md) — Documentation index and source-of-truth map.
3. [docs/PRODUCT.md](docs/PRODUCT.md) — Scope, functional requirements (`FR-01`..`FR-12`), and end-to-end flows.
4. [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — Architecture decisions, topology, reliability/concurrency contracts, degradation rules, and repository layout.
5. [docs/DATA_AND_API.md](docs/DATA_AND_API.md) — PostgreSQL migrations/DDL, state machines, Redis Lua contracts, HTTP/gRPC/Webhook/SSE/CLI contracts, and config/health behavior.
6. [docs/SECURITY.md](docs/SECURITY.md) — Auth boundaries, cryptography, config fail-closed rules, full SSRF dialer range policy, mock-sink control auth, and CI security gates.
7. [docs/IMPLEMENTATION_PLAN.md](docs/IMPLEMENTATION_PLAN.md) — Slice-by-slice implementation record, acceptance evidence, and hardening work.
8. [docs/VERIFICATION.md](docs/VERIFICATION.md) — SLO targets, verification matrix, exact observed local results/blockers, and 3-minute demo script.

## Host Environment Baseline (Observed 2026-12-28)

- `go version go1.26.8 linux/amd64` (module target `go 1.26.0`; CI uses `go-version: '1.26.x'`, Docker builds on `golang:1.26-alpine`)
- `Docker version 29.1.3` CLI installed, but the Docker daemon is unavailable on this host (`docker info` fails)
- Node.js `v22.23.2`, pnpm `12.26.0` (pinned in CI/Dockerfile)
- `sqlc v1.30.0`, `golangci-lint v2.5.0`, `govulncheck v1.1.4`, and `buf v1.66.1` are run via `go run` or `go install` into `bin/tools`; `k6` and `promtool` are not globally installed on this host.
- Playwright uses Chromium revision 1260 by default; the cached Chromium `1248` binary can be supplied via `PLAYWRIGHT_EXECUTABLE_PATH` for local E2E runs.
