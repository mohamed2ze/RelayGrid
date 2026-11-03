-- name: CountEndpointsByTenant :one
SELECT COUNT(*)::int FROM endpoints WHERE tenant_id = $1;

-- name: CreateEndpoint :one
INSERT INTO endpoints (
  id, tenant_id, url, event_types, secret_ciphertext, secret_nonce,
  status, max_rps, max_concurrency, max_attempts
)
VALUES ($1, $2, $3, $4, $5, $6, 'ACTIVE', $7, $8, $9)
RETURNING id, tenant_id, url, event_types, status, max_rps, max_concurrency, max_attempts, created_at, updated_at;

-- name: GetEndpointByID :one
SELECT id, tenant_id, url, event_types, status, max_rps, max_concurrency, max_attempts, created_at, updated_at
FROM endpoints
WHERE id = $1 AND tenant_id = $2;

-- name: GetEndpointWithSecretByID :one
SELECT id, tenant_id, url, event_types, secret_ciphertext, secret_nonce, status, max_rps, max_concurrency, max_attempts, created_at, updated_at
FROM endpoints
WHERE id = $1;

-- name: ListEndpointsByTenant :many
SELECT id, tenant_id, url, event_types, status, max_rps, max_concurrency, max_attempts, created_at, updated_at
FROM endpoints
WHERE tenant_id = $1
ORDER BY created_at DESC;

-- name: ListAllEndpoints :many
SELECT id, tenant_id, url, event_types, status, max_rps, max_concurrency, max_attempts, created_at, updated_at
FROM endpoints
ORDER BY created_at DESC
LIMIT $1;

-- name: ListActiveEndpointsWithSecretByTenant :many
SELECT id, tenant_id, url, event_types, secret_ciphertext, secret_nonce, status, max_rps, max_concurrency, max_attempts, created_at, updated_at
FROM endpoints
WHERE tenant_id = $1 AND status = 'ACTIVE'
ORDER BY created_at ASC;

-- name: UpdateEndpoint :one
UPDATE endpoints
SET url = COALESCE(sqlc.narg('url'), url),
    event_types = COALESCE(sqlc.narg('event_types'), event_types),
    status = COALESCE(sqlc.narg('status'), status),
    max_rps = COALESCE(sqlc.narg('max_rps'), max_rps),
    max_concurrency = COALESCE(sqlc.narg('max_concurrency'), max_concurrency),
    max_attempts = COALESCE(sqlc.narg('max_attempts'), max_attempts),
    updated_at = now()
WHERE id = $1 AND tenant_id = $2
RETURNING id, tenant_id, url, event_types, status, max_rps, max_concurrency, max_attempts, created_at, updated_at;

-- name: RotateEndpointSecret :one
UPDATE endpoints
SET secret_ciphertext = $3,
    secret_nonce = $4,
    updated_at = now()
WHERE id = $1 AND tenant_id = $2
RETURNING id, tenant_id, url, event_types, status, max_rps, max_concurrency, max_attempts, created_at, updated_at;
