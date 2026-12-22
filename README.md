# RelayGrid

> **Status:** Implemented across Slices 1–6 (Go API/gRPC/Worker/Relay/CLI/Mock-Sink, PostgreSQL 17 migrations + `sqlc`, NATS JetStream, Redis Lua token bucket & circuit breaker, OTel/Prometheus/Jaeger Compose stack, embedded React 19 Operator Console, CI security workflow). Static checks, unit `-race` tests, `golangci-lint` (0 issues), web build/typecheck/lint/Vitest/Playwright E2E/`pnpm audit`, binary builds, and `docker compose config` passed locally. **Pending local Docker Desktop runtime:** live `testcontainers-go` integration suite, `docker compose up --build --wait`, `k6` load/chaos benchmark, and Trivy/OSV image scans (Docker Desktop daemon was inactive on this host during verification).

**RelayGrid** is a standalone, multi-tenant **Transactional Outbox Relay & Reliable Webhook Delivery Engine** designed in **Go 1.26** (`go.mod` targets `go 1.26.0`), **PostgreSQL 17**, **NATS JetStream**, **Redis 7**, **OpenTelemetry / Prometheus / Jaeger**, and an embedded **TypeScript + React 19** Operator Console.

## Why This Project Exists

Across this workspace, existing applications prove polyglot monolith design, single-database concurrency, and strict verification ([NexaCart](../NexaCart/docs/OPERATIONS.md), [Emplyo](../Emplyo/README.md), [FulfilDesk](../FulfilDesk/README.md), [icpcpua](../icpcpua/docs/architecture/overview.md), [Adversarial-Resilient](../Adversarial-Resilient/docs/architecture.md), [MediTrack](../MediTrack/README.md), [Shadow-Quest](../Shadow-Quest/README.md)), while explicitly deferring:

1. Transactional outbox & brokered event-driven async processing.
2. Multi-replica distributed rate limiting, circuit breaking, and real-time SSE streaming.
3. Reproducible load/chaos verification (`k6` latency SLOs + worker crash recovery + end-to-end OTel traces).
4. Compiled systems/cloud-native infrastructure engineering in **Go**.

`RelayGrid` closes all four gaps as an independent platform without modifying any existing repository.

## Quick Start (Local Development & Demo)

Prerequisites: Go `1.26+`, Node.js `22+`, `pnpm 12+`, Docker with Compose v2+ (`docker compose`).

```bash
cp .env.example .env   # replace placeholders with openssl rand -base64 32 values
make demo-up           # boots Postgres, NATS, Redis, OTel, Prometheus, Jaeger, API, 2x workers, mock-sink + seeds acme-shop
make demo-burst        # publishes 50 order.paid events
```

Open the embedded Operator Console at `http://127.0.0.1:8081` (host port 8080 is remapped to 8081 in `compose.override.yaml` because another local project uses 8080; authenticate with `RELAY_ADMIN_TOKEN` or a scoped `rg_live_...` key), Jaeger at `http://127.0.0.1:16686`, and Prometheus at `http://127.0.0.1:9095`.

### Common Commands

```bash
make generate          # regenerate sqlc DB layer and buf gRPC protobuf stubs
make build             # build web/dist + bin/{relay-api,relay-worker,relayctl,mock-sink}
make test              # run unit tests with -race and statement coverage
make test-integration  # run testcontainers-go suite (requires Docker daemon)
make lint              # go vet, golangci-lint (incl. gosec), web typecheck & eslint
make vuln              # govulncheck + pnpm audit --audit-level=high
make demo-down         # stop local Compose stack
```

## Documentation Index

1. [AGENTS.md](AGENTS.md) — Authority, scope boundaries, non-negotiable rules, and workflow.
2. [docs/README.md](docs/README.md) — Documentation index and source-of-truth map.
3. [docs/PRODUCT.md](docs/PRODUCT.md) — Scope, functional requirements (`FR-01`..`FR-12`), and end-to-end flows.
4. [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — Locked-in architectural decisions, topology, degradation rules, and repo layout.
5. [docs/DATA_AND_API.md](docs/DATA_AND_API.md) — PostgreSQL DDL, state machines, HTTP/gRPC/Webhook/SSE/CLI contracts.
6. [docs/SECURITY.md](docs/SECURITY.md) — SSRF dialer guard, cryptography, auth boundaries, and CI security gates.
7. [docs/IMPLEMENTATION_PLAN.md](docs/IMPLEMENTATION_PLAN.md) — 6 ordered verifiable slices + copy-ready kickoff prompt.
8. [docs/VERIFICATION.md](docs/VERIFICATION.md) — SLO targets, Testcontainers/Playwright/`k6` verification matrix, and 3-minute demo script.

## Host Environment Baseline (Observed 2026-11-01)

- `go version go1.26.8 linux/amd64` (module target `go 1.24` or newer)
- `Docker version 29.1.3`
- `Node.js v22.23.2` and `pnpm` (`/home/mohamed-amin/.local/bin/pnpm`)
- `sqlc`, `k6`, and `golangci-lint` were not globally pre-installed; run them via `go run` / `go tool` or pinned Docker images in `Makefile` / CI.
