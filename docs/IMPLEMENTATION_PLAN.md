# Implementation Plan: RelayGrid

> **Status (2026-12-28):** Slices 1–6 are implemented in the working tree, together with a full review-hardening pass across backend reliability, API/security/config/CLI/mock-sink, the Operator Console, operations/tests/CI/Docker/scripts, and documentation synchronization. Changes are currently uncommitted on branch `main` (latest committed baseline `20b25a7`); nothing has been pushed.
>
> See [VERIFICATION.md](VERIFICATION.md) for the exact local verification snapshot and environment blockers (notably: Docker daemon unavailable, `k6`/`promtool` not installed, host Go 1.26.8 stdlib advisories).

The slice definitions below remain the acceptance baseline. Each slice leaves the repository building and covered by its unit/integration/UI tests; the post-review hardening pass strengthens them further.

---

## Slice 1 — Foundations, Schema, Auth, SSRF Guard & Atomic Outbox Ingestion ✅

- **Delivered:** Go module (`go 1.26.0`), `Makefile`, `compose.yaml`/`compose.override.yaml`, immutable migrations `0001`–`0003`, sqlc queries/generated DB layer, fail-closed config, keyed API-key auth, AES-256-GCM vault, SSRF guard (registration + dial time), endpoint CRUD, and atomic `POST /v1/events` + gRPC `PublishEvent` writing `events` + `outbox_records` + `pg_notify`.
- **Acceptance checks:** 50-goroutine idempotency race, SSRF private/metadata/DNS/mapped-IPv6 blocks, and no plaintext key/secret persistence or logging are covered in `tests/integration/relaygrid_test.go` and unit tests. Integration execution requires Docker; suite compiles locally.

## Slice 2 — Outbox Relay, NATS JetStream & Multi-Worker Signed Dispatch ✅

- **Delivered:** `LISTEN/NOTIFY` + 250 ms fallback relay with short claim transactions, publish outside locks, `Nats-Msg-Id`, claim-token conditional progress persistence, publish backoff, and claim release; JetStream durable pull consumer; replicated `relay-worker` dispatch with lease-fenced delivery claims, `replay_epoch` fencing, HMAC-SHA256 signing, unique attempt numbers, persistence before ACK/NAK, graceful drain, and `cmd/mock-sink`.
- **Acceptance checks:** crash/redelivery, duplicate suppression, signature verification, and trace propagation covered by integration/unit tests and Playwright/mock-sink checks.

## Slice 3 — Distributed Rate Limiting, Circuit Breaker, Retries & DLQ Replay ✅

- **Delivered:** Redis Lua token bucket (`rate:ep:*`), generation-fenced circuit breaker (`cb:ep:*`, local fallback), cluster-wide Redis concurrency leases (`conc:ep:*`, local fallback), `Retry-After`/full-jitter exponential backoff, DLQ transitions, and tenant-scoped single/filtered batch replay via targeted outbox rows (`POST /v1/dlq/replay`, `replay_epoch`).
- **Acceptance checks:** RPS ceiling, circuit transitions/probe fencing, Redis outage degradation, and DLQ redrive are covered by integration tests and expanded unit tests (`internal/circuit/circuit_test.go`, `internal/dispatch/worker_test.go`, `internal/outbox/relay_test.go`).

## Slice 4 — End-to-End OTel Tracing, Metrics, gRPC & `k6` Load/Chaos Suite ✅ (local k6 blocked)

- **Delivered:** gRPC `IngestService/PublishEvent`, W3C `traceparent` persistence/propagation across ingest -> outbox -> broker publish -> worker -> HTTP webhook -> mock-sink, role-scoped Prometheus metrics (`NewMetricsFor`), OTel Collector + Prometheus + Jaeger in Compose, Prometheus alert rules (`deploy/alerts.yml`), `cmd/healthcheck`, and `tests/load/k6-ingest-dispatch.js` plus `tests/load/k6-dispatch-chaos.js` (`K6_MODE=dispatch|chaos`, polling `/v1/chaos/status`, chaos mode set/restored in setup/teardown).
- **Acceptance checks:** tracing/metrics covered by unit tests and live-stack demo/Jaeger flow; k6 scripts are syntactically reviewed but not executed on this host because `k6` is not installed and the Docker daemon is unavailable.

## Slice 5 — Real-Time SSE Stream & Embedded Operator Web Console ✅

- **Delivered:** Redis Pub/Sub -> capped SSE hub (`GET /v1/stream/deliveries`, `delivery_update` frames, 15 s heartbeats, 256 global / 8 per-credential limits, shutdown close) and React 19 + TypeScript + Vite Operator Console embedded via `embed.FS`. The console uses `/v1/me` and `/v1/config`, renders role-aware KPIs/endpoints/circuits/live tail/attempts with Jaeger links, supports tenant-scoped DLQ replay, shows one-time secrets on create/rotate, and hides Chaos unless admin + control URL are enabled.
- **Acceptance checks:** `pnpm --dir web typecheck`, `lint`, Vitest (3/3), `build`, and Playwright E2E (1/1, stubbed API/live SSE frame/endpoint creation/chaos/DLQ replay with zero console errors) pass locally.

## Slice 6 — `relayctl` CLI, Hardened Containers, CI Security Gates & 3-Minute Demo ✅ (Docker-dependent verification blocked)

- **Delivered:** `relayctl` (HTTPS guard, secret file/stdin/env handling, redaction), multi-stage distroless non-root `Dockerfile` with `/healthcheck` and 5 binaries, SHA-pinned `.github/workflows/ci.yml` (generated-code drift, web checks/audit, vet/lint, race unit + Testcontainers merged coverage `>= 80%` excluding generated dirs, `govulncheck`, Compose validation, Playwright E2E, Trivy FS + 4 image scans, OSV scan), `Makefile` targets (`generated-check`, `docker-build`, `test-race`, `test-integration`, etc.), updated demo scripts (`scripts/demo-seed.sh`, `scripts/demo-burst.sh`) and docs.
- **Acceptance checks:** all local non-Docker checks pass; full `make demo-up && make demo-burst`, `docker compose up --build --wait`, image builds/Trivy scans, and live-stack verification remain blocked by the unavailable Docker daemon on this host.

---

## Post-Review Hardening Pass (Implemented)

### Backend Reliability
- Migration `0003_reliability` plus advisory-lock/checksum migration runner (legacy NULL checksum backfill, fail-closed mismatch, one tx per migration).
- Outbox relay: leased claim tokens, publish outside locks with per-publish timeout, conditional publish/fail/release updates, partial-progress persistence, retry backoff; worker delivery claims with `replay_epoch`/token/unexpired-lease fencing, terminal state guards, unique `(delivery_id, attempt_number)`, persistence before ACK/NAK, and idempotent redelivery handling.
- Worker validates envelopes (tenant/event-type mismatch and invalid targeted endpoints terminated; paused endpoints NAK with delay; deleted endpoints ACKed), drains in-flight handlers on shutdown under a detached bounded context, releases probe/concurrency capacity, and main supervises both loops plus metrics health.
- Circuit breaker generation/probe fencing in Redis and local fallback; Redis sorted-set cluster-wide concurrency leases with owner-token release and local fallback; bounded DB pool timeouts; NATS startup retry; role-scoped Prometheus metrics.

### API, Security, Config, CLI & Mock-Sink
- Shared contracts: `GET /v1/me`, `GET /v1/config`, admin/tenant scoping for tenants/stats/lists/SSE/replay, validated `limit`, exact `event_type` filter, cursor pagination, one-time `rotate-secret` response, admin `tenant_id` validation.
- Middleware: per-route RFC 9457 timeout `504`, structured access logs with `trace_id`/error class, per-credential/IP rate limit `429 RATE_LIMITED` + `Retry-After`, panic recovery, SSE caps/close, static asset cache rules and missing-asset `404`, RFC 9457 API `404`/`405`.
- Readiness: API reports PostgreSQL `503`, NATS `unavailable`/`degraded`, Redis `degraded`; worker reports Postgres/NATS/loops/Redis and returns `503` when dependencies/loops are unhealthy.
- Config fail-closed on missing/placeholder/default/uniform secrets, unsafe production flags, invalid URL/numeric/duration values; Jaeger URL validation; mock-sink control URL/token read only in development/test.
- SSRF blocklist expanded to all non-global IPv4/IPv6 ranges; generic API SSRF error; sanitized `<= 4 KiB` response snippets; stdout logging never includes secrets.
- Mock-sink `/control/*` bearer auth with constant-time SHA-256 digest compare (disabled with empty token); modes `200`/`503`/`429`/`410`/`slow`; chaos proxy forwards token.
- `relayctl` HTTPS guard (loopback exempt), URL credential/query/fragment rejection, secret-file/stdin/env/flag handling with size cap, and output/error redaction.

### Frontend Operator Console
- Updated API/types to `/v1/me` and `/v1/config`; role-aware navigation; hides admin-only tenant management and Chaos (unless admin + control URL configured); tenant-scoped DLQ replay/lists; renders one-time secrets on endpoint create/rotate; existing SSE tail, circuit status, attempt/trace inspection, and error handling retained; 3 Vitest tests and 1 Playwright E2E test pass.

### Operations, Tests, CI, Docker & Scripts
- Compose secrets fail closed via `${VAR:?}`; healthchecks use bundled `/healthcheck`; stop grace periods configured; Prometheus loads `deploy/alerts.yml`; CI runs generation drift, lint/vet, race unit + integration coverage with 80% gate excluding generated dirs, `govulncheck`, Compose config, Playwright E2E, Trivy FS/image scans, and OSV scan.
- Added/expanded unit and integration tests (`hardening_test.go`, `worker_test.go`, `relay_test.go`, `migrate_test.go`, config/SSRF/circuit/CLI/mock-sink tests) and `tests/load/k6-dispatch-chaos.js`.
- Demo seed/burst scripts preserve local `.env`/port overrides and use mock-sink control auth.

### Documentation Synchronization
- `README.md`, `docs/README.md`, `PRODUCT.md`, `ARCHITECTURE.md`, `DATA_AND_API.md`, `SECURITY.md`, and `VERIFICATION.md` updated to match the implemented contracts, schema, security controls, commands, and observed verification status.

---

## Remaining External Verification (Requires Environment Support)

1. Start Docker daemon, then run `make test-integration` and `make demo-up` / `make demo-burst` for real PostgreSQL 17 + NATS JetStream + Redis 7 verification and live-stack Playwright E2E (`E2E_BASE_URL=http://127.0.0.1:8081`).
2. Run `docker compose up --build --wait` and image/Trivy scans plus `promtool check rules deploy/alerts.yml` where tooling is available.
3. Run `k6` dispatch and chaos scenarios (`tests/load/k6-dispatch-chaos.js`) and ingestion load (`k6-ingest-dispatch.js`) against the running Compose stack.
4. Run `govulncheck` with a patched Go `1.26.12+` toolchain (or rely on CI `1.26.x` latest patch) to clear stdlib advisories present in host `go1.26.8`, and verify CI's coverage job actually clears the 80% gate with integration results included.

## Continuation Note for a New Chat

Implementation is complete in the working tree; do not re-scaffold. Preserve the user's local `.env` and pre-existing edits to `.env.example`, `compose.override.yaml`, `scripts/demo-seed.sh`, and `scripts/demo-burst.sh`. Ask before committing/pushing. Use [VERIFICATION.md](VERIFICATION.md) for the current test commands, observed results, and blocked checks, and [AGENTS.md](../AGENTS.md) for non-negotiable rules.
