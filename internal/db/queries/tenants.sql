-- name: CreateTenant :one
INSERT INTO tenants (id, name, status)
VALUES ($1, $2, 'ACTIVE')
RETURNING id, name, status, created_at;

-- name: GetTenantByID :one
SELECT id, name, status, created_at
FROM tenants
WHERE id = $1;

-- name: GetTenantByName :one
SELECT id, name, status, created_at
FROM tenants
WHERE name = $1;

-- name: ListTenants :many
SELECT id, name, status, created_at
FROM tenants
ORDER BY created_at DESC
LIMIT $1;
