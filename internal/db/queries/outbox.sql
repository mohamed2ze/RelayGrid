-- name: InsertOutboxRecord :one
INSERT INTO outbox_records (id, event_id, tenant_id, event_type, target_endpoint_id, replay_job_id)
VALUES ($1, $2, $3, $4, $5, $6)
RETURNING id, event_id, tenant_id, event_type, target_endpoint_id, replay_job_id, created_at, published_at;

-- name: ClaimUnpublishedOutbox :many
SELECT o.id, o.event_id, o.tenant_id, o.event_type, o.target_endpoint_id, o.replay_job_id, o.created_at,
       e.trace_context
FROM outbox_records o
JOIN events e ON e.id = o.event_id
WHERE o.published_at IS NULL
ORDER BY o.created_at ASC
LIMIT $1
FOR UPDATE OF o SKIP LOCKED;

-- name: MarkOutboxPublished :exec
UPDATE outbox_records
SET published_at = now()
WHERE id = ANY($1::uuid[]);

-- name: CountUnpublishedOutbox :one
SELECT COUNT(*)::int FROM outbox_records WHERE published_at IS NULL;
