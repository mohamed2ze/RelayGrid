# Verification Plan & Demo Runbook: RelayGrid

## 1. Non-Functional Targets

| Metric | Target (Local 4-Core Compose) | Verification Method |
|---|---|---|
| Ingestion Latency | `p95 <= 15 ms`, `p99 <= 30 ms` at `1,000 events/s` | `tests/load/k6-ingest-dispatch.js` |
| End-to-End Dispatch | `p95 <= 150 ms` (`sink_received_at - event_created_at`) at `500 events/s` | `k6` + Mock Sink timestamp delta |
| Delivery Reliability | `0` lost events across worker `SIGKILL`; `<= 1` `SUCCEEDED` row per delivery | Testcontainers crash test + `k6` chaos run |
| Go Test Coverage | `>= 80%` statement coverage on `internal/...` with `-race` enabled | `go test -race -coverprofile=coverage.out` |

## 2. Verification Matrix

1. **Unit Tests (`go test -race ./internal/...`):**
   - HMAC-SHA256 signature generation/verification & replay window bounds.
   - Exponential backoff + full jitter clamping.
   - SSRF URL/IP/CIDR validation (IPv4, IPv6, IPv4-mapped IPv6, DNS rebinding).
   - AES-256-GCM secret round-trip & secret redaction.
2. **Integration Tests (`testcontainers-go` — Real Postgres 17, NATS JetStream, Redis 7):**
   - 50-goroutine concurrent `Idempotency-Key` race test.
   - Outbox `LISTEN/NOTIFY` + `SKIP LOCKED` multi-relay claim non-overlap test.
   - 2-worker `SIGKILL`/context-cancel crash redelivery test.
   - Combined multi-worker Redis token-bucket RPS ceiling test.
   - Circuit breaker `CLOSED -> OPEN -> HALF_OPEN -> CLOSED` transition test.
   - Redis outage fallback cap verification.
   - Full DLQ transition + `POST /v1/dlq/replay` redrive verification.
3. **Frontend & E2E (`web/`):**
   - `pnpm typecheck`, `pnpm lint`, `pnpm test` (Vitest), `pnpm test:e2e` (Playwright live SSE + DLQ replay).
4. **Load & Chaos (`k6`):**
   - `k6 run tests/load/k6-ingest-dispatch.js` while issuing `docker kill -s KILL relaygrid-worker-1`.
5. **CI & Security Gates (`.github/workflows/ci.yml`):**
   - SHA-pinned Actions (`actions/checkout`, `actions/setup-go`, `pnpm/action-setup`).
   - `golangci-lint`, `go vet`, `go test -race`, coverage ratchet (`>= 80%`), `govulncheck`.
   - `docker compose config --quiet`, Trivy FS & image scan (`HIGH,CRITICAL`), OSV Scanner.

## 3. Turnkey 3-Minute Portfolio Demo Script

1. **Boot (`make demo-up`):** Starts Postgres 17, NATS JetStream, Redis 7, `relay-api`, 2x `relay-worker`, `mock-sink`, OTel Collector, Prometheus, and Jaeger; seeds tenant `acme-shop` + 2 endpoints pointing to `mock-sink`.
2. **Act 1 — Live Happy Path (45 s):** Run `make demo-burst` (publishes 50 `order.paid` events). Open Console at `http://localhost:8081` and watch SSE Live Tail stream `ACCEPTED -> DELIVERED` with verified HMAC badges and latency metrics.
3. **Act 2 — Chaos & Crash Resilience (75 s):** Toggle `mock-sink` to `503 Failing` in the Console Chaos panel and publish 30 events. Watch 5 consecutive failures trip the shared Redis **Circuit Breaker to `OPEN`**, protecting the sink while exhausted deliveries route to **DLQ**. Mid-burst, run `docker kill relaygrid-worker-1` and show `relay-worker-2` absorbing redeliveries without drops.
4. **Act 3 — Recovery & Trace Waterfall (60 s):** Switch `mock-sink` back to `200 Healthy`, click **Replay DLQ**, watch all 30 deliveries drain to `DELIVERED`, and open a `trace_id` in Jaeger (`http://localhost:16686`) displaying the unbroken span chain: `POST /v1/events -> OutboxRelay -> NATS JetStream -> Worker -> MockSink`.

## 4. Verification Status Snapshot (2026-12-22)

- **Passed locally:**
  - `go build ./...`, `go vet ./...`, `bin/{relay-api,relay-worker,relayctl,mock-sink}` builds
  - `golangci-lint v2.5.0` (`0 issues`, including `gosec`)
  - `go test -race ./internal/... ./cmd/...` (all 17 unit-tested packages pass; non-generated statement coverage `29.6%` unit-only, excluding DB/NATS/Redis integration paths)
  - `go test -tags=integration -c ./tests/integration` (compiles cleanly)
  - `pnpm --dir web typecheck`, `lint`, `test` (`vitest 5.1.2`, 2/2 passed), `test:e2e` (Playwright stubbed-API E2E against cached Chromium, 1/1 passed with 0 console errors), `build`, `audit --audit-level=high` (`0` high/critical vulnerabilities)
  - `docker compose config --quiet`
- **Requires Docker / external patch:**
  - `tests/integration` (`testcontainers-go`), `docker compose up --build --wait`, `k6` load/chaos benchmark, and Trivy/OSV container scans could not run because Docker Desktop daemon was inactive on this host.
  - `govulncheck` reported `golang.org/x/net` (patched to `v0.64.0`) and stdlib advisories in host `go1.26.8` (fixed in `go1.26.12`; `Dockerfile` and CI use `golang:1.26-alpine` / `setup-go` for patched builds without mutating host Go).
  - Live-stack Playwright E2E (`E2E_BASE_URL=http://127.0.0.1:8081`) requires Compose running; default E2E uses `PLAYWRIGHT_EXECUTABLE_PATH` when reusing a cached Chromium binary.
