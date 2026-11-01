# Implementation Plan: RelayGrid

Implement the slices in strict order. Each slice leaves the repository building, tested, and verifiable before advancing.

---

## Slice 1 — Foundations, Schema, Auth, SSRF Guard & Atomic Outbox Ingestion

- **Goal:** Establish Go module, repository tooling, PostgreSQL 17 schema + `sqlc`, API key auth, AES-256-GCM secret vault, DNS-rebinding-safe SSRF guard, endpoint CRUD, and atomic `POST /v1/events` writing `events` + `outbox_records` + `pg_notify`.
- **Key Modules:** `go.mod`, `Makefile`, `compose.yaml` (postgres/nats/redis), `migrations/0001_init.up.sql`, `sqlc.yaml`, `internal/db/`, `internal/auth/`, `internal/crypto/`, `internal/ssrf/`, `internal/ingest/`, `cmd/relay-api/`.
- **Prerequisites:** Go 1.24+ (`go1.26.8` verified on host), Docker (`29.1.3` verified).
- **Acceptance Criteria:**
  - `50` concurrent identical `POST /v1/events` requests with the same `Idempotency-Key` produce exactly `1` `events` row and `1` `outbox_records` row (`1` `202`, `49` `200` with `deduplicated: true`).
  - SSRF guard blocks `127.0.0.1`, `169.254.169.254`, `10.0.0.1`, `::1`, `::ffff:127.0.0.1`, URL credentials, and mock DNS resolving to private IPs when `ALLOW_PRIVATE_SINKS=false`.
  - Plaintext API keys and `whsec_...` secrets never appear in database columns, logs, or GET responses.
- **Verification:** `go test -race ./internal/...` + `testcontainers-go` PostgreSQL 17 integration suite.

## Slice 2 — Outbox Relay, NATS JetStream & Multi-Worker Signed Dispatch

- **Goal:** Build `LISTEN/NOTIFY` + 250 ms `FOR UPDATE SKIP LOCKED` Outbox Relay publishing to NATS JetStream (`Nats-Msg-Id`), replicated `relay-worker` consumers dispatching `HMAC-SHA256` signed POSTs, `deliveries` + `delivery_attempts` recording, and `cmd/mock-sink`.
- **Key Modules:** `internal/outbox/`, `internal/broker/`, `cmd/relay-worker/`, `cmd/mock-sink/`.
- **Prerequisites:** Slice 1.
- **Acceptance Criteria:**
  - Events flow Postgres -> Outbox Relay -> JetStream -> Worker -> `mock-sink`.
  - `mock-sink` validates `X-Relay-Signature` (`t=...,v1=...`) and rejects stale timestamps (`> 5 min`) or tampered bodies.
  - Killing 1 of 2 running workers mid-flight before JetStream `ACK` results in `AckWait` redelivery to the surviving worker with zero lost events and no duplicate `SUCCEEDED` attempts.
- **Verification:** `testcontainers-go` (`Postgres 17 + NATS JetStream`) test with 2 worker goroutines/processes where one context is cancelled mid-dispatch.

## Slice 3 — Distributed Rate Limiting, Circuit Breaker, Retries & DLQ Replay

- **Goal:** Add Redis Lua distributed token-bucket rate limiter, Redis shared circuit breaker (`CLOSED`/`OPEN`/`HALF_OPEN`), JetStream `NakWithDelay` jittered exponential backoff, DLQ transition rules, and `GET /v1/dlq` + `POST /v1/dlq/replay`.
- **Key Modules:** `internal/circuit/`, `internal/dlq/`, Redis Lua scripts, Redis-unavailable fallback cap.
- **Prerequisites:** Slice 2.
- **Acceptance Criteria:**
  - Two concurrent workers sharing Redis never exceed endpoint `max_rps`.
  - Five consecutive `503`s flip shared circuit state to `OPEN` for 30 s; single `HALF_OPEN` probe closes circuit on `200`.
  - Exhausted retries and non-retryable `4xx` land in `DLQ`; `POST /v1/dlq/replay` redrives them to `DELIVERED` once sink recovers.
  - Stopping Redis triggers degraded local cap without panics or sink flooding.
- **Verification:** `testcontainers-go` (`Postgres + NATS + Redis`) integration tests for RPS ceiling, circuit breaker transitions, Redis outage degradation, and DLQ replay.

## Slice 4 — End-to-End OTel Tracing, Metrics, gRPC & `k6` Load/Chaos Suite

- **Goal:** Implement gRPC `IngestService/PublishEvent`, W3C `traceparent` propagation (`API -> Outbox -> JetStream -> Worker -> Mock Sink`), Prometheus `/metrics`, OTel Collector + Prometheus + Jaeger in `compose.yaml`, and automated `k6` load + `docker kill` benchmark.
- **Key Modules:** `proto/relay/v1/ingest.proto`, `internal/telemetry/`, `compose.yaml`, `tests/load/k6-ingest-dispatch.js`.
- **Prerequisites:** Slice 3.
- **Acceptance Criteria:**
  - Single `trace_id` connects spans across `relay-api`, `outbox-relay`, `nats`, `relay-worker`, and `mock-sink` in Jaeger.
  - `k6` sustains `1,000 events/s` ingestion at `p95 <= 15 ms`, `p99 <= 30 ms` and `500 events/s` dispatch at `p95 <= 150 ms` locally with `0` lost events during worker `docker kill`.
- **Verification:** `k6 run tests/load/k6-ingest-dispatch.js` + Jaeger trace query smoke script.

## Slice 5 — Real-Time SSE Stream & Embedded Operator Web Console

- **Goal:** Implement Redis Pub/Sub -> SSE `GET /v1/stream/deliveries` and build the TypeScript + React 19 Operator Console embedded via `embed.FS` (KPIs, endpoint manager + circuit status, live delivery tail, attempt/trace links, 1-click DLQ replay, mock-sink chaos toggle).
- **Key Modules:** `internal/stream/`, `web/` (Vite, React, Tailwind, Vitest, Playwright).
- **Prerequisites:** Slice 3 (can overlap Slice 4).
- **Acceptance Criteria:**
  - Delivery transitions appear in browser UI over SSE in `< 200 ms` without polling.
  - Playwright E2E passes across endpoint creation, live tail update, chaos toggle, and DLQ replay with zero console errors.
- **Verification:** `pnpm --dir web typecheck && pnpm --dir web test && pnpm --dir web test:e2e`.

## Slice 6 — `relayctl` CLI, Hardened Containers, CI Security Gates & 3-Minute Demo

- **Goal:** Complete `cmd/relayctl`, multi-stage non-root `Dockerfile`, SHA-pinned `.github/workflows/ci.yml` (`golangci-lint`, `go test -race`, coverage ratchet `>= 80%`, `govulncheck`, Trivy, OSV), `make demo-up` / `make demo-burst`, and final documentation updates.
- **Key Modules:** `cmd/relayctl/`, `Dockerfile`, `.github/workflows/ci.yml`, `Makefile`, `README.md`.
- **Prerequisites:** Slices 1–5.
- **Acceptance Criteria:**
  - Clean `make demo-up && make demo-burst` executes the 3-minute demo cleanly.
  - Local CI checks pass with `>= 80%` Go coverage and zero HIGH/CRITICAL Trivy/OSV/govulncheck findings.
- **Verification:** Full `make verify` + clean `docker compose up --build --wait` + recorded/live demo verification.

---

## Copy-Ready Kickoff Prompt for a New Chat

```text
Read `/home/mohamed-amin/Documents/Projects/RelayGrid/AGENTS.md`, `README.md`, and all docs under `docs/` (`PRODUCT.md`, `ARCHITECTURE.md`, `DATA_AND_API.md`, `SECURITY.md`, `IMPLEMENTATION_PLAN.md`, `VERIFICATION.md`).

Implement RelayGrid slice-by-slice starting with Slice 1 inside `/home/mohamed-amin/Documents/Projects/RelayGrid/` without touching any sibling project directory. Stop after completing and verifying Slice 1 (or continue slice-by-slice if instructed), report exact test/command outputs, and keep all documentation synchronized with actual implemented behavior.
```
