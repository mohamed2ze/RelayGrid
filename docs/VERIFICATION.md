# Verification Plan & Demo Runbook: RelayGrid

## 1. Non-Functional Targets

| Metric | Target | Verification Method |
|---|---|---|
| Ingestion Latency | `p95 <= 15 ms`, `p99 <= 30 ms` at `1,000 events/s` | `tests/load/k6-ingest-dispatch.js` |
| Dispatch Latency | `p95 <= 1000 ms`, `p99 <= 2500 ms` (`DISPATCH_TIMEOUT_MS`, default 10 s delivery deadline) | `tests/load/k6-dispatch-chaos.js` (`K6_MODE=dispatch`) |
| Delivery Reliability | `0` lost events across worker `SIGKILL`; duplicate-safe attempts (unique `(delivery_id, attempt_number)`) | Testcontainers crash/replay suite + k6 chaos run |
| Go Test Coverage | `>= 80%` statement coverage on non-generated packages (`internal/...` + `cmd/...`, excluding `internal/db` and `internal/gen`) with `-race` | CI merges `go test -race` unit + `-tags=integration` profiles and enforces 80% |

## 2. Verification Matrix

1. **Unit Tests (`go test -race -count=1 ./internal/... ./cmd/...`):**
   - API hardening (RFC 9457 `404`/`405`, route timeouts, per-credential/IP rate limiting, readiness states, static asset caching, SSE caps), config fail-closed keys and PGX timeout settings, SSRF ranges/snippet sanitization/dial-time block, circuit local generation fencing, worker/migrate/outbox helpers, stream hub caps/close, telemetry metrics/trace propagation, relayctl URL/secret/redaction behavior, and mock-sink control auth/modes.
   - Crypto: AES-256-GCM round-trip/AAD binding, keyed key hashing, HMAC-SHA256 webhook signature verification, replay-window bounds; backoff/jitter clamping; eventspec validation.
2. **Integration Tests (`go test -race -tags=integration -v -timeout=5m ./tests/integration/...` — real PostgreSQL 17, NATS JetStream, Redis 7 via `testcontainers-go`):**
   - `TestIntegration_MigrationChecksumBackfillAndAdvisoryLock`: migration serialization, legacy checksum backfill, mismatch fail-closed.
   - `TestIntegration_OutboxLeaseFencingRelayPartialProgressAndReplay`: leased outbox claims, partial-progress persistence, publish failure backoff, targeted replay.
   - `TestIntegration_WorkerEnvelopeValidationAndTraceChain`: envelope validation/termination, paused/deleted target behavior, end-to-end trace propagation.
   - `TestIntegration_APITenantScopingConfigAndActiveTrace`: tenant/admin scoping, `/v1/me` + `/v1/config`, active span traceparent persistence.
   - `TestIntegration_RedisCircuitGenerationFencing`: generation/probe fencing and stale outcome rejection.
   - `TestIntegration_RedisConcurrencyLeaseTTLAndOwnerRelease`: sorted-set concurrency leases, TTL expiry, owner-checked release.
   - `TestIntegration_ConcurrentIdempotency50Goroutines`: 50 concurrent duplicate events -> 1 event/outbox row (`1` `202`, `49` `200`).
   - `TestIntegration_OutboxDispatchCircuitDLQReplayAndCrashRecovery`: full flow, rate ceiling, circuit transitions, Redis outage degradation, DLQ replay, crash redelivery.
3. **Frontend & E2E (`web/`):**
   - `pnpm typecheck`, `pnpm lint`, `pnpm test` (Vitest: unauthenticated prompt, admin KPIs/replay, tenant role scoping/hidden Chaos), `pnpm build`, `pnpm audit --audit-level=high`.
   - `pnpm test:e2e` (Playwright): endpoint creation with one-time secret, live SSE tail frame, Chaos toggle, DLQ replay, zero console errors. Set `E2E_BASE_URL=http://127.0.0.1:8081` against Compose; otherwise Playwright stubs `/v1/**`.
4. **Load & Chaos (`tests/load/k6-*.js`):**
   - `k6 run tests/load/k6-ingest-dispatch.js` for ingestion throughput/latency (`TARGET_RPS`, `DURATION`, `RELAYGRID_INGEST_KEY`).
   - `K6_MODE=dispatch k6 run tests/load/k6-dispatch-chaos.js` polls `/v1/chaos/status` until mock-sink receives each event and checks p95/p99 thresholds.
   - `K6_MODE=chaos k6 run tests/load/k6-dispatch-chaos.js` sets mock-sink `503` in setup, drives failure/retry traffic, and restores the original mode in teardown (even on threshold failure).
5. **CI & Security Gates (`.github/workflows/ci.yml`):**
   - `go-and-web`: SHA-pinned actions; web install/typecheck/lint/Vitest/build/audit; `make generate` + `git diff --exit-code -- internal/db internal/gen`; `go vet`; `golangci-lint v2.5.0`; race unit + integration tests merged with 80% non-generated coverage gate; `govulncheck v1.1.4`; Compose config validation with generated secrets; Playwright E2E.
   - `security-scan`: Trivy filesystem scan (`HIGH,CRITICAL`, fail) and OSV recursive scan.
   - `docker-images`: builds targets `relay-api`, `relay-worker`, `mock-sink`, `relayctl`, then Trivy image scans each (`HIGH,CRITICAL`, fail).

## 3. Turnkey 3-Minute Portfolio Demo Script

1. **Boot (`make demo-up`):** Starts Postgres 17, NATS JetStream, Redis 7, `relay-api`, 2x `relay-worker`, `mock-sink`, OTel Collector, Prometheus, and Jaeger; seeds tenant `acme-shop` + 2 endpoints pointing to `mock-sink`. Local ports: API `http://127.0.0.1:8081` (override), Postgres `127.0.0.1:15432`, Jaeger `16686`, Prometheus `9095`, mock-sink `9090`.
2. **Act 1 — Live Happy Path (45 s):** Run `make demo-burst` (50 `order.paid` events). Open the Console at `http://127.0.0.1:8081` and sign in with `RELAY_ADMIN_TOKEN`; watch the SSE Live Tail stream `ACCEPTED -> DELIVERED` with verified HMAC badges and latency metrics.
3. **Act 2 — Chaos & Crash Resilience (75 s):** Toggle `mock-sink` to `503 Failing` in the Console Chaos panel and publish 30 events. Watch 5 consecutive failures trip the shared Redis **Circuit Breaker to `OPEN`**, protecting the sink while exhausted deliveries route to **DLQ**. Mid-burst, run `docker kill relaygrid-worker-1` and show `relay-worker-2` absorbing redeliveries without drops (lease expiry + JetStream `AckWait` redelivery).
4. **Act 3 — Recovery & Trace Waterfall (60 s):** Switch `mock-sink` back to `200 Healthy`, click **Replay DLQ**, watch all 30 deliveries drain to `DELIVERED`, and open a `trace_id` in Jaeger (`http://localhost:16686`) showing the unbroken span chain: `POST /v1/events` (or gRPC) -> `ingest.Publish` -> `OutboxRelay` / `broker.PublishOutbox` -> NATS JetStream -> `worker.HandleMessage` -> `worker.DispatchHTTP` -> `mock-sink`.

## 4. Local Verification Status (2026-12-28)

Host baseline: `go version go1.26.8 linux/amd64`, Node `v22.23.2`, pnpm `12.26.0`, Docker CLI `29.1.3` installed but **daemon unavailable**, `k6` and `promtool` not installed, cached Playwright Chromium `1248` available.

### Passed locally

- `go vet ./...` — passed.
- `go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.5.0 run ./...` — `0 issues` (including `gosec`).
- `go test -race -count=1 -coverpkg=./internal/... -coverprofile=/tmp/opencode/coverage.unit-final2.out ./internal/... ./cmd/...` — all 21 tested packages passed (`internal/*` 18 packages + `cmd/{mock-sink,relayctl,healthcheck}`; `cmd/relay-api` and `cmd/relay-worker` have no test files). Filtering `internal/db/` and `internal/gen/` gives **42.0%** unit-only non-generated statement coverage; the `>= 80%` gate depends on the Docker-backed integration suite (not executed here).
- `go test -race -count=1 ./internal/... ./cmd/...` — passed after final code edits (all 21 tested packages ok; coverage-equivalent run logged in `/tmp/opencode/go-unit-final2.log`).
- `make generate` — passed; SHA-256 hashes of all files under `internal/db`, `internal/db/queries`, and `internal/gen` were identical before/after (drift-free/idempotent).
- `go test -tags=integration -c -o /tmp/opencode/integration-final.test ./tests/integration` — compiled cleanly (suite **not executed**: Docker daemon unavailable).
- `make build` — passed: built web `dist/` plus `bin/{relay-api,relay-worker,relayctl,mock-sink,healthcheck}`.
- `go run ./cmd/relayctl --help` — passed (usage output, rc 0).
- `pnpm --dir web typecheck`, `lint`, `test` (**3/3 Vitest tests**, `vitest 5.1.2`), `build`, `audit --audit-level=high` (`0` high/critical advisories) — passed.
- `PLAYWRIGHT_EXECUTABLE_PATH=/home/mohamed-amin/.cache/ms-playwright/chromium-1248/chrome-linux64/chrome pnpm --dir web test:e2e` — passed (`1/1`, zero console errors).
- `bash -n scripts/demo-seed.sh scripts/demo-burst.sh` — passed.
- YAML parsing of `deploy/alerts.yml`, `deploy/prometheus.yml`, `compose.yaml`, `.github/workflows/ci.yml` — passed. (`compose.override.yaml` uses Compose's `!override` tag, which generic PyYAML cannot parse.)
- `docker compose config --quiet` with local `.env` secrets — passed; Compose fails closed when required secrets are absent (`${VAR:?}`). `.env` was not modified or printed.
- `git diff --check` — passed (no whitespace errors).

### Blocked / external prerequisites

- **Docker daemon unavailable (`docker info` fails):** could not execute `testcontainers-go` integration tests, `docker compose up --build --wait`, `make demo-up` / `demo-burst`, container image builds, Trivy FS/image scans, live-stack Playwright E2E (`E2E_BASE_URL=http://127.0.0.1:8081`), or CI merged-coverage gate verification. Integration tests only compile cleanly locally.
- **`k6` and `promtool` not installed:** k6 load/chaos scripts were reviewed for syntax/contract but not executed; `promtool check rules deploy/alerts.yml` could not run. YAML structure validated instead.
- **`govulncheck v1.1.4` (host Go 1.26.8):** exits non-zero with **19 reachable standard-library advisories** (GO-2026-7052, 7051, 7049, 7039, 7037, 6859, 6809, 6617, 6613, 6612, 6611, 6610, 6609, 6608, 6607, 6605, 6603, 6600, 6599) fixed in Go `1.26.9`–`1.26.12`; output also notes one non-called imported-package finding and one non-called module finding. The repository's `go.mod` targets `go 1.26.0`; CI uses `go-version: '1.26.x'` and Docker uses `golang:1.26-alpine`, which resolve to patched toolchains without mutating host Go. No host Go upgrade was performed.
- **Playwright default browser revision mismatch:** local default expects Chromium revision 1260 headless shell; E2E passed using cached Chromium `1248` via `PLAYWRIGHT_EXECUTABLE_PATH`. CI installs its matching browser.

## 5. Security Scan Snapshot

- `pnpm audit --audit-level=high`: clean locally (0 high/critical).
- `govulncheck`: only host-toolchain stdlib reachable findings as listed above; rerun in CI with latest Go 1.26 patch and inspect any remaining advisories before release.
- Trivy/OSV require network/Docker and run in CI (`security-scan` and `docker-images` jobs); not executed locally.

## 6. Pre-Publication Checklist

- [ ] Run `make test-integration` and verify `tests/integration` passes against Docker.
- [ ] Run `make demo-up && make demo-burst` and live E2E against `E2E_BASE_URL`.
- [ ] Run `k6` dispatch/chaos and ingest load checks; run `promtool check rules deploy/alerts.yml`.
- [ ] Verify CI go-and-web job including merged coverage `>= 80%`, `govulncheck`, and Playwright E2E.
- [ ] Verify Trivy/OSV CI jobs pass with zero HIGH/CRITICAL findings.
- [ ] Review working-tree diff for secrets and unrelated edits before requesting commit/push authorization.
