export type CircuitState = 'CLOSED' | 'OPEN' | 'HALF_OPEN';
export type DeliveryStatus = 'PENDING' | 'RETRY_SCHEDULED' | 'DELIVERED' | 'DLQ';

export interface CircuitSnapshot {
  state: CircuitState;
  failures: number;
  open_until?: string;
  degraded?: boolean;
}

export interface Endpoint {
  id: string;
  tenant_id: string;
  url: string;
  event_types: string[];
  status: 'ACTIVE' | 'PAUSED';
  max_rps: number;
  max_concurrency: number;
  max_attempts: number;
  created_at: string;
  updated_at: string;
  circuit: CircuitSnapshot;
  signing_secret?: string;
}

export interface Tenant {
  id: string;
  name: string;
  status: 'ACTIVE' | 'SUSPENDED';
  created_at: string;
}

export interface Delivery {
  id: string;
  event_id: string;
  endpoint_id: string;
  endpoint_url: string;
  tenant_id: string;
  event_type: string;
  idempotency_key: string;
  status: DeliveryStatus;
  attempt_count: number;
  next_attempt_at?: string;
  last_error?: string;
  trace_context?: string;
  updated_at: string;
}

export interface DeliveryAttempt {
  id: string;
  delivery_id: string;
  attempt_number: number;
  worker_id: string;
  http_status?: number;
  latency_ms: number;
  outcome: string;
  response_snippet?: string;
  trace_id?: string;
  created_at: string;
}

export interface DeliveryUpdate {
  delivery_id: string;
  event_id: string;
  endpoint_id: string;
  tenant_id: string;
  event_type: string;
  status: DeliveryStatus;
  attempt: number;
  http_status?: number;
  latency_ms: number;
  outcome?: string;
  trace_id?: string;
  ts: string;
}

export interface MeResponse {
  is_admin: boolean;
  scopes: string[];
  tenant_id: string;
  chaos_enabled: boolean;
}

export interface ConfigResponse {
  jaeger_base_url: string;
}

export interface StatsResponse {
  pending: number;
  retry_scheduled: number;
  delivered: number;
  dlq: number;
  outbox_unpublished: number;
  redis_degraded: boolean;
}

export interface MockSinkEvent {
  received_at: string;
  event_id: string;
  delivery_id: string;
  event_type: string;
  trace_id?: string;
  signature_verified?: boolean;
  signature_error?: string;
  response_status: number;
  body: string;
}

export interface MockSinkStatus {
  mode: string;
  delay_ms: number;
  total_counter: number;
  events: MockSinkEvent[];
}

export interface ProblemError {
  status: number;
  code: string;
  title: string;
  detail?: string;
  trace_id?: string;
}
