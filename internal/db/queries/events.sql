-- name: InsertEvent :one
INSERT INTO events (id, tenant_id, idempotency_key, event_type, payload, trace_context)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
RETURNING id, tenant_id, idempotency_key, event_type, payload, trace_context, created_at;

-- name: GetEventByIdempotencyKey :one
SELECT id, tenant_id, idempotency_key, event_type, payload, trace_context, created_at
FROM events
WHERE tenant_id = $1 AND idempotency_key = $2;

-- name: GetEventByID :one
SELECT id, tenant_id, idempotency_key, event_type, payload, trace_context, created_at
FROM events
WHERE id = $1;
