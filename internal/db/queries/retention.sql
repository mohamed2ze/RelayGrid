-- name: PrunePublishedOutbox :execrows
DELETE FROM outbox_records
WHERE id IN (
  SELECT id
  FROM outbox_records
  WHERE published_at IS NOT NULL
    AND published_at < sqlc.arg('cutoff')::timestamptz
  ORDER BY published_at ASC
  LIMIT sqlc.arg('batch_size')::int
  FOR UPDATE SKIP LOCKED
);

-- name: PruneDeliveredAttempts :execrows
DELETE FROM delivery_attempts
WHERE id IN (
  SELECT da.id
  FROM delivery_attempts da
  JOIN deliveries d ON d.id = da.delivery_id
  WHERE da.created_at < sqlc.arg('cutoff')::timestamptz
    AND d.status = 'DELIVERED'
  ORDER BY da.created_at ASC
  LIMIT sqlc.arg('batch_size')::int
  FOR UPDATE OF da SKIP LOCKED
);

-- name: PruneCompletedEvents :execrows
DELETE FROM events
WHERE id IN (
  SELECT e.id
  FROM events e
  WHERE e.created_at < sqlc.arg('cutoff')::timestamptz
    AND NOT EXISTS (
      SELECT 1 FROM outbox_records o
      WHERE o.event_id = e.id AND o.published_at IS NULL
    )
    AND NOT EXISTS (
      SELECT 1 FROM deliveries d
      WHERE d.event_id = e.id AND d.status <> 'DELIVERED'
    )
  ORDER BY e.created_at ASC
  LIMIT sqlc.arg('batch_size')::int
  FOR UPDATE OF e SKIP LOCKED
);
