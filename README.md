# RelayGrid

> **Status:** Documentation-only handoff (awaiting implementation authorization). No source code, database, or containers have been created yet.

**RelayGrid** is a standalone, multi-tenant **Transactional Outbox Relay & Reliable Webhook Delivery Engine** designed in **Go 1.24+**, **PostgreSQL 17**, **NATS JetStream**, **Redis 7**, **OpenTelemetry / Prometheus / Jaeger**, and an embedded **TypeScript + React 19** Operator Console.

## Why This Project Exists

Across this workspace, existing applications prove polyglot monolith design, single-database concurrency, and strict verification ([NexaCart](../NexaCart/docs/OPERATIONS.md), [Emplyo](../Emplyo/README.md), [FulfilDesk](../FulfilDesk/README.md), [icpcpua](../icpcpua/docs/architecture/overview.md), [Adversarial-Resilient](../Adversarial-Resilient/docs/architecture.md), [MediTrack](../MediTrack/README.md), [Shadow-Quest](../Shadow-Quest/README.md)), while explicitly deferring:

1. Transactional outbox & brokered event-driven async processing.
2. Multi-replica distributed rate limiting, circuit breaking, and real-time SSE streaming.
3. Reproducible load/chaos verification (`k6` latency SLOs + worker crash recovery + end-to-end OTel traces).
4. Compiled systems/cloud-native infrastructure engineering in **Go**.

`RelayGrid` closes all four gaps as an independent platform without modifying any existing repository.

## Reading Order for the Implementing Agent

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
