import type {
  ConfigResponse,
  Delivery,
  DeliveryAttempt,
  DeliveryUpdate,
  Endpoint,
  MeResponse,
  MockSinkStatus,
  ProblemError,
  StatsResponse,
  Tenant,
} from './types';

export class ApiError extends Error {
  readonly problem: ProblemError;
  constructor(problem: ProblemError) {
    super(problem.detail ? `${problem.title}: ${problem.detail}` : problem.title);
    this.problem = problem;
  }
}

async function request<T>(token: string, path: string, init: RequestInit = {}): Promise<T> {
  const headers = new Headers(init.headers);
  if (token) {
    headers.set('Authorization', `Bearer ${token}`);
  }
  if (init.body && !headers.has('Content-Type')) {
    headers.set('Content-Type', 'application/json');
  }
  const resp = await fetch(path, { ...init, headers });
  if (!resp.ok) {
    const fallback: ProblemError = {
      status: resp.status,
      code: 'HTTP_ERROR',
      title: resp.statusText || `HTTP ${resp.status}`,
    };
    try {
      const body = (await resp.json()) as Partial<ProblemError>;
      throw new ApiError({
        status: body.status ?? resp.status,
        code: body.code ?? fallback.code,
        title: body.title ?? fallback.title,
        detail: body.detail,
        trace_id: body.trace_id,
      });
    } catch (err) {
      if (err instanceof ApiError) throw err;
      throw new ApiError(fallback);
    }
  }
  return (await resp.json()) as T;
}

export const api = {
  getMe: (token: string) => request<MeResponse>(token, '/v1/me'),
  getConfig: (token: string) => request<ConfigResponse>(token, '/v1/config'),
  getStats: (token: string) => request<StatsResponse>(token, '/v1/stats'),
  listTenants: (token: string) => request<{ items: Tenant[] }>(token, '/v1/tenants'),
  createTenant: (token: string, name: string) =>
    request<Tenant>(token, '/v1/tenants', {
      method: 'POST',
      body: JSON.stringify({ name }),
    }),
  listEndpoints: (token: string, tenantId?: string) =>
    request<{ items: Endpoint[] }>(
      token,
      tenantId ? `/v1/endpoints?tenant_id=${encodeURIComponent(tenantId)}` : '/v1/endpoints',
    ),
  createEndpoint: (
    token: string,
    payload: {
      tenant_id?: string;
      url: string;
      event_types: string[];
      max_rps: number;
      max_concurrency: number;
      max_attempts: number;
    },
  ) =>
    request<Endpoint>(token, '/v1/endpoints', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  updateEndpoint: (
    token: string,
    id: string,
    payload: Partial<{
      status: 'ACTIVE' | 'PAUSED';
      max_rps: number;
      max_concurrency: number;
      max_attempts: number;
      tenant_id: string;
    }>,
  ) =>
    request<Endpoint>(token, `/v1/endpoints/${encodeURIComponent(id)}`, {
      method: 'PATCH',
      body: JSON.stringify(payload),
    }),
  listDeliveries: (token: string, params: URLSearchParams) =>
    request<{ items: Delivery[]; next_cursor?: string }>(token, `/v1/deliveries?${params.toString()}`),
  listDLQ: (token: string, params: URLSearchParams) =>
    request<{ items: Delivery[]; next_cursor?: string }>(token, `/v1/dlq?${params.toString()}`),
  getDeliveryAttempts: (token: string, id: string) =>
    request<{ delivery: Delivery; attempts: DeliveryAttempt[] }>(
      token,
      `/v1/deliveries/${encodeURIComponent(id)}`,
    ),
  replayDLQ: (
    token: string,
    payload: {
      tenant_id?: string;
      delivery_id?: string;
      endpoint_id?: string;
      event_type?: string;
      limit?: number;
    },
  ) =>
    request<{ requeued_count: number; replay_job_id: string }>(token, '/v1/dlq/replay', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  publishTestEvent: (
    token: string,
    payload: { tenant_id?: string; event_type: string; idempotency_key: string; payload: Record<string, unknown> },
  ) =>
    request<{ event_id: string; deduplicated: boolean }>(token, '/v1/events', {
      method: 'POST',
      headers: { 'Idempotency-Key': payload.idempotency_key },
      body: JSON.stringify({ event_type: payload.event_type, payload: payload.payload }),
    }),
  getChaosStatus: (token: string) => request<MockSinkStatus>(token, '/v1/chaos/status'),
  setChaosMode: (token: string, mode: string, delayMs?: number) =>
    request<{ mode: string; delay_ms: number }>(token, '/v1/chaos/mode', {
      method: 'POST',
      body: JSON.stringify({ mode, delay_ms: delayMs ?? 3000 }),
    }),
  resetChaos: (token: string) =>
    request<{ status: string }>(token, '/v1/chaos/reset', { method: 'POST' }),
};

// Stream SSE frames via fetch() so bearer tokens stay in the Authorization header
// rather than leaking in query strings or server access logs.
export function connectDeliveryStream(
  token: string,
  onUpdate: (update: DeliveryUpdate) => void,
  onStatus: (state: 'connected' | 'reconnecting' | 'error') => void,
): () => void {
  const controller = new AbortController();
  let stopped = false;

  const run = async () => {
    let backoffMs = 500;
    while (!stopped) {
      try {
        const resp = await fetch('/v1/stream/deliveries', {
          method: 'GET',
          headers: {
            Authorization: `Bearer ${token}`,
            Accept: 'text/event-stream',
          },
          signal: controller.signal,
        });
        if (!resp.ok || !resp.body) {
          onStatus('error');
          if (resp.status === 401 || resp.status === 403) {
            return;
          }
          throw new Error(`SSE HTTP ${resp.status}`);
        }
        backoffMs = 500;
        onStatus('connected');

        const reader = resp.body.getReader();
        const decoder = new TextDecoder();
        let buffer = '';
        let currentEvent = '';
        let currentData: string[] = [];

        while (!stopped) {
          const { value, done } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });
          const lines = buffer.split(/\r?\n/);
          buffer = lines.pop() ?? '';

          for (const line of lines) {
            if (line === '') {
              if (currentEvent === 'delivery_update' && currentData.length > 0) {
                try {
                  onUpdate(JSON.parse(currentData.join('\n')) as DeliveryUpdate);
                } catch {
                  // Ignore malformed frame.
                }
              }
              currentEvent = '';
              currentData = [];
            } else if (line.startsWith('event:')) {
              currentEvent = line.slice(6).trim();
            } else if (line.startsWith('data:')) {
              currentData.push(line.slice(5).trim());
            }
          }
        }
      } catch {
        if (stopped) return;
        onStatus('reconnecting');
      }
      if (!stopped) {
        await new Promise((resolve) => setTimeout(resolve, backoffMs));
        backoffMs = Math.min(5000, backoffMs * 2);
      }
    }
  };

  void run();
  return () => {
    stopped = true;
    controller.abort();
  };
}
