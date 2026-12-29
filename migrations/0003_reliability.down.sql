DROP INDEX IF EXISTS idx_delivery_attempts_delivery_attempt_num;
DROP INDEX IF EXISTS idx_deliveries_claimable;
DROP INDEX IF EXISTS idx_outbox_claimable;

ALTER TABLE deliveries
  DROP COLUMN IF EXISTS claimed_until,
  DROP COLUMN IF EXISTS claimed_at,
  DROP COLUMN IF EXISTS claimed_by,
  DROP COLUMN IF EXISTS claim_token,
  DROP COLUMN IF EXISTS replay_epoch;

ALTER TABLE outbox_records
  DROP COLUMN IF EXISTS last_publish_error,
  DROP COLUMN IF EXISTS next_publish_at,
  DROP COLUMN IF EXISTS publish_attempts,
  DROP COLUMN IF EXISTS claim_token,
  DROP COLUMN IF EXISTS claimed_until,
  DROP COLUMN IF EXISTS claimed_at;
