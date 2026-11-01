# Agent Instructions: RelayGrid

## Current State and Authority

This directory is currently a **documentation-only handoff**. When starting a new session here, follow the user's explicit request:

- If the user asks only to review, explain, or refine the specification, do **not** scaffold code, run containers, or install packages.
- When the user explicitly authorizes implementation (for example, "implement Slice 1" or "build RelayGrid"), proceed slice-by-slice following [docs/IMPLEMENTATION_PLAN.md](docs/IMPLEMENTATION_PLAN.md).

## Read Before Implementation

Read in this order before writing code:

1. [README.md](README.md)
2. [docs/README.md](docs/README.md)
3. [docs/PRODUCT.md](docs/PRODUCT.md)
4. [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
5. [docs/DATA_AND_API.md](docs/DATA_AND_API.md)
6. [docs/SECURITY.md](docs/SECURITY.md)
7. [docs/IMPLEMENTATION_PLAN.md](docs/IMPLEMENTATION_PLAN.md)
8. [docs/VERIFICATION.md](docs/VERIFICATION.md)

## Action Boundaries

When implementation is authorized, you may:

- Create and edit files strictly inside `/home/mohamed-amin/Documents/Projects/RelayGrid/`.
- Initialize a Go module (`go.mod`), `web/` frontend (`pnpm`), SQL migrations, Docker Compose stack, CI workflows, and tests inside `RelayGrid/`.
- Use `go run` / `go tool` or Docker containers for `sqlc`, `golang-migrate`, `golangci-lint`, `govulncheck`, and `k6` without mutating global host toolchains.
- Run local `RelayGrid` unit tests, `testcontainers-go` suites, Playwright E2E tests, and local Docker Compose / `k6` verification.

Ask separately before:

- Modifying, running, or touching any sibling project (`NexaCart/`, `Emplyo/`, `FulfilDesk/`, `icpcpua/`, `Adversarial-Resilient/`, `MediTrack/`, `Shadow-Quest/`).
- Installing global OS packages, modifying system certificates, or adding paid/external cloud dependencies.
- Pushing to a remote repository or deploying outside localhost (unless explicitly requested).

## Non-Negotiable Implementation Rules

1. **No dual-write shortcuts:** `POST /v1/events` and gRPC `Publish` must write `events` + `outbox_records` inside one PostgreSQL ACID transaction and emit `pg_notify('outbox_events', ...)`. Never publish to NATS JetStream inside the API request handler.
2. **Real dependencies in integration tests:** Use `testcontainers-go` against real PostgreSQL 17, NATS JetStream, and Redis 7. Do not replace PostgreSQL with SQLite or in-memory mocks for concurrency/outbox/idempotency verification.
3. **SSRF protection at registration AND dial time:** Validate URLs on write and enforce IP/CIDR blocking inside `net.Dialer.Control` post-DNS resolution. Disable HTTP redirects (`http.ErrUseLastResponse`). `ALLOW_PRIVATE_SINKS=true` is strictly for local dev/Compose mock-sink testing and must fail closed if enabled alongside production flags.
4. **Secret hygiene:** Never store or log plaintext API keys or webhook secrets. API keys use keyed `HMAC-SHA256` digests; webhook signing secrets (`whsec_...`) use `AES-256-GCM` encryption at rest (`RELAY_MASTER_KEY`). Never commit `.env`.
5. **Immutable migrations & generated code:** Never edit an applied SQL migration; add a new sequential migration instead. Keep `sqlc` generated files cleanly regenerated from `internal/db/queries/`.
6. **Honest verification:** Never weaken assertions, skip `-race`, or lower coverage gates to pass CI. Only report checks as passing if you ran them after your final edit and observed all cases pass.
7. **Keep docs synchronized:** Update [README.md](README.md) (changing status from handoff to implemented) and the relevant `docs/*.md` files as slices are completed.
