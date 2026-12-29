-- Reliability hardening: outbox claim leases/backoff, delivery claim fencing and replay epochs.
ALTER TABLE outbox_records
  ADD COLUMN claimed_at TIMESTAMPTZ,
  ADD COLUMN claimed_until TIMESTAMPTZ,
  ADD COLUMN claim_token UUID,
  ADD COLUMN publish_attempts INT NOT NULL DEFAULT 0,
  ADD COLUMN next_publish_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  ADD COLUMN last_publish_error TEXT;

CREATE INDEX idx_outbox_claimable
  ON outbox_records (next_publish_at, created_at)
  WHERE published_at IS NULL;

ALTER TABLE deliveries
  ADD COLUMN replay_epoch INT NOT NULL DEFAULT 0,
  ADD COLUMN claim_token UUID,
  ADD COLUMN claimed_by TEXT,
  ADD COLUMN claimed_at TIMESTAMPTZ,
  ADD COLUMN claimed_until TIMESTAMPTZ;

CREATE INDEX idx_deliveries_claimable
  ON deliveries (updated_at)
  WHERE status IN ('PENDING', 'RETRY_SCHEDULED');

CREATE UNIQUE INDEX idx_delivery_attempts_delivery_attempt_num
  ON delivery_attempts (delivery_id, attempt_number);
