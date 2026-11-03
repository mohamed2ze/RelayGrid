-- name: EnsureDelivery :one
INSERT INTO deliveries (id, event_id, endpoint_id, tenant_id, status, attempt_count)
VALUES ($1, $2, $3, $4, 'PENDING', 0)
ON CONFLICT (event_id, endpoint_id) DO UPDATE
  SET event_id = EXCLUDED.event_id
RETURNING id, event_id, endpoint_id, tenant_id, status, attempt_count, next_attempt_at, last_error, updated_at;

-- name: GetDeliveryForUpdate :one
SELECT id, event_id, endpoint_id, tenant_id, status, attempt_count, next_attempt_at, last_error, updated_at
FROM deliveries
WHERE id = $1
FOR UPDATE;

-- name: UpdateDeliveryState :one
UPDATE deliveries
SET status = $2,
    attempt_count = $3,
    next_attempt_at = $4,
    last_error = $5,
    updated_at = now()
WHERE id = $1
RETURNING id, event_id, endpoint_id, tenant_id, status, attempt_count, next_attempt_at, last_error, updated_at;

-- name: InsertDeliveryAttempt :one
INSERT INTO delivery_attempts (
  id, delivery_id, attempt_number, worker_id, http_status, latency_ms, outcome, response_snippet, trace_id
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
RETURNING id, delivery_id, attempt_number, worker_id, http_status, latency_ms, outcome, response_snippet, trace_id, created_at;

-- name: NextAttemptNumber :one
SELECT (COALESCE(MAX(attempt_number), 0) + 1)::int
FROM delivery_attempts
WHERE delivery_id = $1;

-- name: ListDeliveryAttempts :many
SELECT id, delivery_id, attempt_number, worker_id, http_status, latency_ms, outcome, response_snippet, trace_id, created_at
FROM delivery_attempts
WHERE delivery_id = $1
ORDER BY created_at DESC
LIMIT $2;

-- name: GetDeliveryByID :one
SELECT d.id, d.event_id, d.endpoint_id, d.tenant_id, d.status, d.attempt_count, d.next_attempt_at, d.last_error, d.updated_at,
       e.event_type, e.idempotency_key, e.trace_context, ep.url AS endpoint_url
FROM deliveries d
JOIN events e ON e.id = d.event_id
JOIN endpoints ep ON ep.id = d.endpoint_id
WHERE d.id = $1
  AND (sqlc.narg('tenant_id')::uuid IS NULL OR d.tenant_id = sqlc.narg('tenant_id'));

-- name: ListDeliveries :many
SELECT d.id, d.event_id, d.endpoint_id, d.tenant_id, d.status, d.attempt_count, d.next_attempt_at, d.last_error, d.updated_at,
       e.event_type, e.idempotency_key, e.trace_context, ep.url AS endpoint_url
FROM deliveries d
JOIN events e ON e.id = d.event_id
JOIN endpoints ep ON ep.id = d.endpoint_id
WHERE (sqlc.narg('tenant_id')::uuid IS NULL OR d.tenant_id = sqlc.narg('tenant_id'))
  AND (sqlc.narg('endpoint_id')::uuid IS NULL OR d.endpoint_id = sqlc.narg('endpoint_id'))
  AND (sqlc.narg('status')::text IS NULL OR d.status = sqlc.narg('status'))
  AND (sqlc.narg('event_type')::text IS NULL OR e.event_type = sqlc.narg('event_type'))
  AND (sqlc.narg('from_ts')::timestamptz IS NULL OR d.updated_at >= sqlc.narg('from_ts'))
  AND (sqlc.narg('to_ts')::timestamptz IS NULL OR d.updated_at <= sqlc.narg('to_ts'))
  AND (sqlc.narg('cursor_ts')::timestamptz IS NULL OR (d.updated_at, d.id) < (sqlc.narg('cursor_ts'), sqlc.narg('cursor_id')::uuid))
ORDER BY d.updated_at DESC, d.id DESC
LIMIT $1;

-- name: SelectDLQForReplay :many
SELECT d.id, d.event_id, d.endpoint_id, d.tenant_id, e.event_type
FROM deliveries d
JOIN events e ON e.id = d.event_id
WHERE d.status = 'DLQ'
  AND (sqlc.narg('tenant_id')::uuid IS NULL OR d.tenant_id = sqlc.narg('tenant_id'))
  AND (sqlc.narg('delivery_id')::uuid IS NULL OR d.id = sqlc.narg('delivery_id'))
  AND (sqlc.narg('endpoint_id')::uuid IS NULL OR d.endpoint_id = sqlc.narg('endpoint_id'))
  AND (sqlc.narg('event_type')::text IS NULL OR e.event_type = sqlc.narg('event_type'))
  AND (sqlc.narg('from_ts')::timestamptz IS NULL OR d.updated_at >= sqlc.narg('from_ts'))
  AND (sqlc.narg('to_ts')::timestamptz IS NULL OR d.updated_at <= sqlc.narg('to_ts'))
ORDER BY d.updated_at ASC
LIMIT $1
FOR UPDATE OF d SKIP LOCKED;

-- name: ResetDeliveryForReplay :exec
UPDATE deliveries
SET status = 'PENDING',
    attempt_count = 0,
    next_attempt_at = NULL,
    last_error = NULL,
    updated_at = now()
WHERE id = ANY($1::uuid[]);

-- name: DeliveryStats :one
SELECT
  COUNT(*) FILTER (WHERE status = 'PENDING')::int AS pending,
  COUNT(*) FILTER (WHERE status = 'RETRY_SCHEDULED')::int AS retry_scheduled,
  COUNT(*) FILTER (WHERE status = 'DELIVERED')::int AS delivered,
  COUNT(*) FILTER (WHERE status = 'DLQ')::int AS dlq
FROM deliveries
WHERE (sqlc.narg('tenant_id')::uuid IS NULL OR tenant_id = sqlc.narg('tenant_id'));
