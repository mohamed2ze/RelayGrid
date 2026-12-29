-- Indexes to keep periodic retention pruning bounded and avoid full table scans.
CREATE INDEX idx_outbox_published_at
  ON outbox_records (published_at)
  WHERE published_at IS NOT NULL;

CREATE INDEX idx_delivery_attempts_created_at
  ON delivery_attempts (created_at);

CREATE INDEX idx_events_created_at
  ON events (created_at);
