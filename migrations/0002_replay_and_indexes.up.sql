-- Support targeted DLQ replay through the transactional outbox without re-fan-out.
ALTER TABLE outbox_records
  ADD COLUMN target_endpoint_id UUID REFERENCES endpoints(id) ON DELETE CASCADE,
  ADD COLUMN replay_job_id UUID;

CREATE INDEX idx_api_keys_tenant_created
  ON api_keys (tenant_id, created_at DESC);

CREATE INDEX idx_deliveries_tenant_updated
  ON deliveries (tenant_id, updated_at DESC);

CREATE INDEX idx_delivery_attempts_delivery_created
  ON delivery_attempts (delivery_id, created_at DESC);

CREATE INDEX idx_events_tenant_created
  ON events (tenant_id, created_at DESC);
