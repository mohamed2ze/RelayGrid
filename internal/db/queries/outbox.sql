-- name: InsertOutboxRecord :one
INSERT INTO outbox_records (id, event_id, tenant_id, event_type, target_endpoint_id, replay_job_id)
VALUES ($1, $2, $3, $4, $5, $6)
RETURNING id, event_id, tenant_id, event_type, target_endpoint_id, replay_job_id, created_at, published_at;

-- name: ClaimUnpublishedOutbox :many
WITH candidates AS (
  SELECT o.id
  FROM outbox_records o
  WHERE o.published_at IS NULL
    AND o.next_publish_at <= now()
    AND (o.claimed_until IS NULL OR o.claimed_until <= now())
  ORDER BY o.created_at ASC
  LIMIT $1
  FOR UPDATE OF o SKIP LOCKED
)
UPDATE outbox_records o
SET claimed_at = now(),
    claimed_until = now() + make_interval(secs => sqlc.arg(lease_seconds)::double precision),
    claim_token = sqlc.arg(claim_token)::uuid
FROM candidates c
WHERE o.id = c.id
RETURNING o.id, o.event_id, o.tenant_id, o.event_type, o.target_endpoint_id, o.replay_job_id,
          o.created_at, o.publish_attempts,
          (SELECT e.trace_context FROM events e WHERE e.id = o.event_id) AS trace_context;

-- name: MarkOutboxPublished :execrows
UPDATE outbox_records
SET published_at = now(),
    claimed_at = NULL,
    claimed_until = NULL,
    claim_token = NULL,
    next_publish_at = now(),
    last_publish_error = NULL
WHERE id = ANY(sqlc.arg(ids)::uuid[])
  AND claim_token = sqlc.arg(claim_token)::uuid
  AND published_at IS NULL;

-- name: MarkOutboxPublishFailed :execrows
UPDATE outbox_records
SET claimed_at = NULL,
    claimed_until = NULL,
    claim_token = NULL,
    publish_attempts = publish_attempts + 1,
    next_publish_at = now() + make_interval(secs => sqlc.arg(delay_seconds)::double precision),
    last_publish_error = sqlc.arg(last_error)
WHERE id = sqlc.arg(id)
  AND claim_token = sqlc.arg(claim_token)::uuid
  AND published_at IS NULL;

-- name: ReleaseOutboxClaims :execrows
UPDATE outbox_records
SET claimed_at = NULL,
    claimed_until = NULL,
    claim_token = NULL
WHERE id = ANY(sqlc.arg(ids)::uuid[])
  AND claim_token = sqlc.arg(claim_token)::uuid
  AND published_at IS NULL;

-- name: CountUnpublishedOutbox :one
SELECT COUNT(*)::int FROM outbox_records WHERE published_at IS NULL;

-- name: CountUnpublishedOutboxByTenant :one
SELECT COUNT(*)::int
FROM outbox_records
WHERE published_at IS NULL AND tenant_id = sqlc.arg(tenant_id)::uuid;
