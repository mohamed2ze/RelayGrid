DROP INDEX IF EXISTS idx_events_tenant_created;
DROP INDEX IF EXISTS idx_delivery_attempts_delivery_created;
DROP INDEX IF EXISTS idx_deliveries_tenant_updated;
DROP INDEX IF EXISTS idx_api_keys_tenant_created;

ALTER TABLE outbox_records
  DROP COLUMN IF EXISTS replay_job_id,
  DROP COLUMN IF EXISTS target_endpoint_id;
