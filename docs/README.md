# RelayGrid Documentation Index

| Document | Purpose & Source of Truth |
|---|---|
| [README.md](../README.md) | Project overview, implemented status, setup, environment, commands, and host baseline |
| [AGENTS.md](../AGENTS.md) | Agent authority boundaries and non-negotiable engineering rules |
| [PRODUCT.md](PRODUCT.md) | Vision, MVP vs non-goals, functional requirements (`FR-01`..`FR-12`), and core E2E flows |
| [ARCHITECTURE.md](ARCHITECTURE.md) | Locked-in decisions, system topology, component responsibilities, reliability/concurrency contracts, failure modes, and repo layout |
| [DATA_AND_API.md](DATA_AND_API.md) | PostgreSQL migrations/DDL, state machines, Redis Lua/lease contracts, REST/gRPC/Webhook/SSE/CLI specs, health, and runtime behavior |
| [SECURITY.md](SECURITY.md) | Auth, fail-closed config, encryption at rest, full SSRF dialer policy, rate/SSE caps, mock-sink control auth, and supply-chain gates |
| [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md) | Slice-by-slice implementation record, acceptance evidence, hardening pass, and continuation prompt |
| [VERIFICATION.md](VERIFICATION.md) | SLO targets, test strategy, exact observed local results/blockers, CI workflow gates, and 3-minute demo script |

## Operational Files

- [compose.yaml](../compose.yaml) / [compose.override.yaml](../compose.override.yaml) — local Postgres 17, NATS JetStream, Redis 7, OTel Collector, Prometheus, Jaeger, `relay-api`, 2x `relay-worker`, and `mock-sink` stack. The override maps local Postgres to `15432` and API HTTP to `8081`.
- [deploy/otel-collector.yaml](../deploy/otel-collector.yaml), [deploy/prometheus.yml](../deploy/prometheus.yml), and [deploy/alerts.yml](../deploy/alerts.yml) — OTLP gRPC trace pipeline and Prometheus scrape/alert rules.
- [.github/workflows/ci.yml](../.github/workflows/ci.yml) — Go/Web lint, generated-code drift, race unit + Testcontainers integration coverage gate (`>= 80%` non-generated), `govulncheck`, Compose config, Playwright E2E, Trivy FS/image scans, and OSV Scanner.
- [scripts/demo-seed.sh](../scripts/demo-seed.sh) / [scripts/demo-burst.sh](../scripts/demo-burst.sh) — idempotent local demo seeding (with mock-sink control auth) and event burst.
- [tests/load/k6-ingest-dispatch.js](../tests/load/k6-ingest-dispatch.js) / [tests/load/k6-dispatch-chaos.js](../tests/load/k6-dispatch-chaos.js) — ingestion throughput/latency and dispatch/chaos load checks.
