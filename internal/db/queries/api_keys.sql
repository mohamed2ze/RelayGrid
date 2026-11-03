-- name: CreateAPIKey :one
INSERT INTO api_keys (id, tenant_id, key_prefix, key_hash, scope)
VALUES ($1, $2, $3, $4, $5)
RETURNING id, tenant_id, key_prefix, scope, revoked_at, created_at;

-- name: GetActiveAPIKeyByHash :one
SELECT k.id, k.tenant_id, k.key_prefix, k.key_hash, k.scope, k.revoked_at, k.created_at,
       t.status AS tenant_status
FROM api_keys k
JOIN tenants t ON t.id = k.tenant_id
WHERE k.key_hash = $1
  AND k.revoked_at IS NULL;

-- name: ListAPIKeysByTenant :many
SELECT id, tenant_id, key_prefix, scope, revoked_at, created_at
FROM api_keys
WHERE tenant_id = $1
ORDER BY created_at DESC;

-- name: RevokeAPIKey :execrows
UPDATE api_keys
SET revoked_at = now()
WHERE id = $1 AND tenant_id = $2 AND revoked_at IS NULL;
