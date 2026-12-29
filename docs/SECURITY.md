# Security Architecture & Threat Controls: RelayGrid

## 1. Authentication & Authorization Boundaries

- **Tenant API Keys (`rg_live_...`):**
  - Generated from 32 cryptographically random bytes (`crypto/rand`) encoded as `rg_live_<base64url>`.
  - Plaintext key is returned **only once** on creation (`POST /v1/tenants/{id}/keys`); list responses expose metadata only.
  - Stored as `HMAC-SHA256(RELAY_KEY_PEPPER, raw_key)` in `api_keys.key_hash` and verified with constant-time comparison (`hmac.Equal`). Lookup failures do not distinguish unknown vs revoked keys.
  - Scopes: `ingest` (`POST /v1/events`, gRPC `PublishEvent`), `manage` (endpoints, DLQ replay), `read` (deliveries/DLQ/stats/SSE); `/v1/me` and `/v1/config` accept any valid credential.
  - Suspended tenants return `403 TENANT_SUSPENDED`. Tenant keys are forced to their own tenant on all list/stats/SSE queries and replay; cross-tenant resource lookups return `404`, and replay attempts naming another tenant return `403 TENANT_FORBIDDEN`.
- **Admin Token (`RELAY_ADMIN_TOKEN`):**
  - Required for `relay-api`; at least 24 characters; compared in constant time (`subtle.ConstantTimeCompare`).
  - Admin-only routes: tenant and key lifecycle, cross-tenant endpoint management, bulk DLQ replay, and the mock-sink chaos proxy. Admin ingestion requires an explicit `X-Tenant-Id`; gRPC ingestion does not accept admin tokens.
- **Browser/API hardening:**
  - Security headers on all responses: strict CSP (`default-src 'self'; connect-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; script-src 'self'; frame-ancestors 'none'; base-uri 'self'`), `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`.
  - `/v1/*` responses are `Cache-Control: no-store`; static `/assets/*` are immutable and missing assets return `404`; `index.html` is `no-cache`.
  - Optional CORS scopes only exact configured origins (`CORS_ALLOWED_ORIGINS`) and does not enable credentials.

## 2. Fail-Closed Configuration & Secret Hygiene

`internal/config` validates both `relay-api` and `relay-worker` at startup:

- `RELAY_ENV` defaults to `production`; only `development`, `test`, or `production` are accepted. `ALLOW_PRIVATE_SINKS=true` is forbidden in production; mock-sink control URL/token are ignored (forced empty) outside development/test.
- `RELAY_MASTER_KEY` is required and must decode to exactly 32 bytes of standard base64; `RELAY_KEY_PEPPER` is required and must decode to at least 32 bytes.
- Outside `RELAY_ENV=test`, both keys reject uniform bytes, known default keys, and placeholder substrings (`change-me`, `placeholder`, `example`, `insecure`, `default`, etc.). `RELAY_ADMIN_TOKEN` rejects placeholder/default values in all environments and must be 24+ characters for `relay-api`.
- `DATABASE_URL` is required for every service; `NATS_URL` is required for `relay-worker`. Integer bounds and positive durations are enforced for all tuning variables.
- `JAEGER_BASE_URL` must be `http`/`https`, have a host, and contain no userinfo, query, or fragment.
- `config.NewPGXPoolConfig` enforces `5 s` connect, `10 s` statement, `5 s` lock, and `15 s` idle-in-transaction timeouts to prevent stalled DB sessions from pinning handlers.
- Compose requires `RELAY_MASTER_KEY`, `RELAY_KEY_PEPPER`, and `RELAY_ADMIN_TOKEN` through `${VAR:?}` expansion and therefore fails closed when absent. `.env` is never committed; `.env.example` contains placeholders that config validation rejects until replaced.
- Secrets are never stored or logged in plaintext: API keys are keyed hashes, webhook signing secrets are AES-256-GCM ciphertext, and structured logs contain request metadata/status/trace IDs rather than credentials.

## 3. Cryptographic Protection at Rest & In Transit

- **Webhook Signing Secrets (`whsec_...`):**
  - Generated from 32 random bytes and encrypted with AES-256-GCM using `RELAY_MASTER_KEY` plus unique random 12-byte nonces. Encryption binds the endpoint ID as AAD; worker decryption uses the same AAD.
  - Decrypted strictly in memory immediately before signing; never logged, returned by list/get routes, or included in SSE frames. Plaintext appears only once in endpoint-create or rotate-secret responses.
- **Outbound Signatures:** `X-Relay-Signature: t=<unix>,v1=<hex>` where `v1 = HMAC-SHA256(secret, "<unix>.<raw_body>")`; verification is constant-time (`hmac.Equal`) and enforces a default `5 min` timestamp skew window.
- **Mock Sink Control Auth:** `/control/*` requires `Authorization: Bearer <MOCK_SINK_CONTROL_TOKEN>`. The supplied token and expected token are SHA-256 hashed and compared with `subtle.ConstantTimeCompare`; an empty configured token disables all `/control/*` routes with `404`. `/webhook` and `/healthz` remain open by design.
- **Chaos Proxy:** `/v1/chaos/*` exists only when `MOCK_SINK_CONTROL_URL` is configured (ignored in production), requires admin auth, caps proxied request bodies at `8 KiB`, and forwards the control token server-side without exposing it to clients.

## 4. SSRF & Outbound Webhook Hardening

`internal/ssrf` applies defense-in-depth at registration and dial time:

1. **Registration-Time URL Validation (`POST`/`PATCH /v1/endpoints`):**
   - Require `http` or `https`; reject embedded `userinfo`, missing host, fragments, and URLs longer than `2048` bytes.
   - When `ALLOW_PRIVATE_SINKS=false` (all production deployments): reject `localhost`, `*.localhost`, `*.local`, `*.internal`, blocked literal IPs, and resolve DNS to reject if **any** returned address is blocked. Unresolvable hosts fail validation (`400 VALIDATION_ERROR`); blocked destinations return `422 SSRF_BLOCKED` with a generic public message (`Destination URL is not permitted`) while detailed reasons stay server-side.
   - `ALLOW_PRIVATE_SINKS=true` is development/test-only and is rejected when `RELAY_ENV=production`.
2. **Dial-Time `net.Dialer.Control` Validation (DNS Rebinding Safe):**
   - After DNS resolution and immediately before `connect(2)`, every resolved IP literal is checked; any blocked address aborts the dial (`ErrBlockedAddress`). Non-literal dial addresses and zoned IPv6 addresses are rejected.
   - Blocked IPv4 ranges: `0.0.0.0/8`, `10.0.0.0/8`, `100.64.0.0/10` (CGNAT), `127.0.0.0/8`, `169.254.0.0/16` (link-local/cloud metadata), `172.16.0.0/12`, `192.0.0.0/24`, `192.0.2.0/24`, `192.88.99.0/24`, `192.168.0.0/16`, `198.18.0.0/15`, `198.51.100.0/24`, `203.0.113.0/24`, `224.0.0.0/4` (multicast), `240.0.0.0/4`.
   - Blocked IPv6 ranges (also checking IPv4-mapped IPv6 after `Unmap()`): `::/128`, `::1/128`, `::/96`, `64:ff9b::/96`, `64:ff9b:1::/48`, `100::/64`, `2001::/32` (Teredo), `2001:db8::/32`, `2002::/16` (6to4), `fc00::/7` (ULA), `fe80::/10` (link-local), `ff00::/8` (multicast). Unspecified, private, loopback, link-local, interface-local, multicast, invalid, and zoned addresses are always blocked.
3. **HTTP Client Hardening:**
   - Redirects disabled (`CheckRedirect` returns `http.ErrUseLastResponse`); 3xx responses follow the non-retryable DLQ path rather than following `Location`.
   - Transport proxies are disabled (`Proxy: nil`) so `HTTP_PROXY`/`HTTPS_PROXY` cannot bypass dial-time controls.
   - Defaults: `5 s` dial / TLS handshake timeout, `10 s` total request timeout, `ResponseHeaderTimeout = totalTimeout`.
   - Response body read capped with `io.LimitReader` to `64 KiB`; `ReadSnippet` strips ANSI CSI/OSC sequences and control characters, replaces invalid UTF-8, and truncates to `<= 4 KiB` for diagnostic storage without splitting multibyte characters.

## 5. API Resource, Rate & Abuse Controls

- Ingress rate limiting: per-credential (`SHA-256(Authorization)`) or per-IP in-memory token bucket for `/v1/*`, default `2000 RPS` / `4000 burst`, `429 RATE_LIMITED` with `Retry-After`; idle buckets pruned after 10 minutes.
- Per-route HTTP timeouts for non-SSE `/v1` handlers (`10 s` default, `15 s` for ingest/replay), returning RFC 9457 `504 REQUEST_TIMEOUT` without partially written responses.
- SSE caps: `256` global subscribers per API process and `8` per credential, `429 SSE_LIMIT_REACHED` with `Retry-After: 5`; hub close unblocks handlers during shutdown.
- Request caps: event payload `256 KiB` (`413 PAYLOAD_TOO_LARGE`), strict JSON decode limits per route (tenants `16 KiB`, keys `8 KiB`, endpoints `32 KiB`, replay `16 KiB`, chaos proxy `8 KiB`), gRPC message `512 KiB`, mock-sink webhook `512 KiB`.
- Endpoint limits: max `100` endpoints per tenant, `1..50` event patterns per endpoint, `max_rps 1..1000`, `max_concurrency 1..50`, `max_attempts 1..10`.
- Distributed endpoint dispatch controls: Redis token bucket per endpoint, generation-fenced circuit breaker, and cluster-wide concurrency lease sorted set, all with bounded local fallbacks when Redis is unavailable.

## 6. CLI, Migration & Supply-Chain Controls

- **`relayctl`:** requires HTTPS for non-loopback `RELAYGRID_URL` (HTTP allowed only for loopback hosts); rejects embedded URL credentials/query/fragment. Signing secret can be supplied via `--secret-file <path|->`, `--secret-stdin`, `RELAYGRID_SIGNING_SECRET`, or `--secret`, with file/stdin reads capped at `8192` bytes and exactly one explicit source allowed. CLI output/errors redact `RELAYGRID_TOKEN`, `RELAYGRID_SIGNING_SECRET`, and the resolved signing secret.
- **Migrations:** applied inside a PostgreSQL session advisory lock with per-file SHA-256 checksums and fail-closed mismatch detection; files are immutable and one transaction per migration prevents partial application.
- **Containers:** multi-stage `Dockerfile` statically builds binaries (`CGO_ENABLED=0`, trimmed) and ships on `gcr.io/distroless/static-debian12:nonroot` with `USER nonroot:nonroot` and a stdlib-only `/healthcheck` probe (no shell/curl needed).
- **CI security gates (`.github/workflows/ci.yml`):** SHA-pinned Actions; web `pnpm audit --audit-level=high`; generated-code drift check; `go vet`; `golangci-lint v2.5.0` (including `gosec`); race unit + Testcontainers integration tests with `>= 80%` non-generated coverage gate; `govulncheck v1.1.4`; Compose config validation with generated secrets; Playwright E2E; Trivy filesystem and per-image `relay-api`/`relay-worker`/`mock-sink`/`relayctl` scans failing on `HIGH`/`CRITICAL`; and OSV recursive dependency scan.
