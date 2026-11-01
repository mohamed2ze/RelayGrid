# Security Architecture & Threat Controls: RelayGrid

## 1. Authentication & Authorization Boundaries

- **Tenant API Keys (`rg_live_<random>`):**
  - Generated from 32 cryptographically random bytes (`crypto/rand`).
  - Plaintext key is returned **only once** on creation.
  - Stored in `api_keys.key_hash` as `HMAC-SHA256(RELAY_KEY_PEPPER, raw_key)` and verified with constant-time comparison (`hmac.Equal`).
  - Enforced scopes: `ingest` (`POST /v1/events`, gRPC `PublishEvent`), `manage` (endpoints, DLQ replay), `read` (delivery queries, SSE stream).
  - Tenant isolation: Every query and SSE filter binds strictly to the authenticated `tenant_id` (cross-tenant IDs return `404`, never leaking existence).
- **Operator Console / Admin API:**
  - Protected by `RELAY_ADMIN_TOKEN` (separate from tenant keys) for multi-tenant Console views and tenant creation.
  - Console serves strict security headers (`Content-Security-Policy`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`, `Cache-Control: no-store` on API responses).

## 2. Cryptographic Protection at Rest

- **Webhook Signing Secrets (`whsec_...`):**
  - Encrypted before database write using `AES-256-GCM` with `RELAY_MASTER_KEY` (32-byte key) and unique random 12-byte nonces (`secret_nonce`).
  - Decrypted strictly in memory inside `relay-worker` immediately prior to signing; never logged, serialized in API list responses, or exposed in SSE payloads.

## 3. SSRF & Outbound Webhook Hardening

Webhook dispatchers are prime SSRF targets. `internal/ssrf` must enforce defense-in-depth:

1. **Registration-Time URL Validation (`POST`/`PATCH /v1/endpoints`):**
   - Require `http` or `https` scheme (`https` recommended in production).
   - Reject embedded `userinfo` (`https://user:pass@host`).
   - Reject literal private/special IP hosts unless `ALLOW_PRIVATE_SINKS=true`.
2. **Dial-Time `net.Dialer.Control` Validation (DNS Rebinding Safe):**
   - Inspect the resolved target IP address *immediately before TCP connect* inside `net.Dialer.Control`.
   - Block all non-global/special ranges:
     - IPv4: `0.0.0.0/8`, `10.0.0.0/8`, `100.64.0.0/10` (CGNAT), `127.0.0.0/8`, `169.254.0.0/16` (link-local & cloud metadata `169.254.169.254`), `172.16.0.0/12`, `192.0.0.0/24`, `192.168.0.0/16`, `224.0.0.0/4` (multicast), `240.0.0.0/4`.
     - IPv6: `::/128`, `::1/128`, `fc00::/7` (ULA), `fe80::/10` (link-local), `ff00::/8` (multicast), and IPv4-mapped IPv6 (`::ffff:...`) unwrapped and checked against IPv4 blocks.
   - `ALLOW_PRIVATE_SINKS=true` is permitted **only** when `RELAY_ENV=development` (or `test`) so Compose's `mock-sink` works locally; refuse startup if `RELAY_ENV=production` and `ALLOW_PRIVATE_SINKS=true`.
3. **HTTP Client Hardening:**
   - Redirects disabled (`CheckRedirect` returns `http.ErrUseLastResponse`).
   - `DialContext` timeout: `5 s`; total request timeout: `10 s`.
   - Response body capped via `io.LimitReader(resp.Body, 64*1024)` (preventing memory exhaustion from tarpits/infinite streams); diagnostic `response_snippet` truncated to `<= 4 KiB` and sanitized.

## 4. Input, Resource & Supply-Chain Controls

- Ingestion body cap: `256 KiB` (`http.MaxBytesReader`) returning `413` (`PAYLOAD_TOO_LARGE`).
- Max endpoints per tenant (MVP): `100`.
- Multi-stage non-root `Dockerfile` (`USER nonroot:nonroot` or unprivileged UID).
- CI security gates: `govulncheck`, `golangci-lint` (including `gosec` rules), `pnpm audit`, Trivy FS & image scan (`HIGH`/`CRITICAL` fail build), OSV Scanner, and SHA-pinned GitHub Actions.
