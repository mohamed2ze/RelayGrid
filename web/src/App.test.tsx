import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { App } from './App';

function jsonResponse(body: unknown, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

describe('RelayGrid Operator Console', () => {
  beforeEach(() => {
    sessionStorage.clear();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('prompts for token when unauthenticated', () => {
    render(<App />);
    expect(screen.getByRole('heading', { name: /RelayGrid Console/i })).toBeTruthy();
    expect(screen.getByPlaceholderText(/RELAY_ADMIN_TOKEN/i)).toBeTruthy();
  });

  it('connects with operator token and renders KPIs and DLQ replay', async () => {
    let replayBody: Record<string, unknown> | null = null;
    const fetchMock = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.endsWith('/v1/me')) {
        return jsonResponse({
          is_admin: true,
          scopes: ['admin'],
          tenant_id: '',
          chaos_enabled: true,
        });
      }
      if (url.endsWith('/v1/config')) {
        return jsonResponse({ jaeger_base_url: 'http://jaeger.test:16686' });
      }
      if (url.endsWith('/v1/stats')) {
        return jsonResponse({
          pending: 1,
          retry_scheduled: 2,
          delivered: 42,
          dlq: 3,
          outbox_unpublished: 0,
          redis_degraded: false,
        });
      }
      if (url.startsWith('/v1/endpoints')) {
        return jsonResponse({
          items: [
            {
              id: 'ep-1',
              tenant_id: 't-1',
              url: 'http://mock-sink:9090/webhook',
              event_types: ['order.*'],
              status: 'ACTIVE',
              max_rps: 50,
              max_concurrency: 10,
              max_attempts: 5,
              created_at: new Date().toISOString(),
              updated_at: new Date().toISOString(),
              circuit: { state: 'OPEN', failures: 5 },
            },
          ],
        });
      }
      if (url.startsWith('/v1/deliveries')) {
        return jsonResponse({ items: [] });
      }
      if (url.startsWith('/v1/dlq?')) {
        return jsonResponse({
          items: [
            {
              id: 'dlv-1',
              event_id: 'evt-1',
              endpoint_id: 'ep-1',
              endpoint_url: 'http://mock-sink:9090/webhook',
              tenant_id: 't-1',
              event_type: 'order.paid',
              idempotency_key: 'ord-1',
              status: 'DLQ',
              attempt_count: 5,
              last_error: 'HTTP 503',
              updated_at: new Date().toISOString(),
            },
          ],
        });
      }
      if (url.endsWith('/v1/tenants')) {
        return jsonResponse({ items: [{ id: 't-1', name: 'acme-shop', status: 'ACTIVE', created_at: new Date().toISOString() }] });
      }
      if (url.endsWith('/v1/chaos/status')) {
        return jsonResponse({ mode: '200', delay_ms: 3000, total_counter: 10, events: [] });
      }
      if (url.endsWith('/v1/dlq/replay')) {
        replayBody = JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>;
        return jsonResponse({ requeued_count: 1, replay_job_id: 'job-1' }, 202);
      }
      if (url.endsWith('/v1/stream/deliveries')) {
        return new Response(': connected\n\n', {
          status: 200,
          headers: { 'Content-Type': 'text/event-stream' },
        });
      }
      return jsonResponse({}, 404);
    });

    render(<App />);
    fireEvent.change(screen.getByPlaceholderText(/RELAY_ADMIN_TOKEN/i), {
      target: { value: 'test-admin-token-0123456789' },
    });
    fireEvent.click(screen.getByRole('button', { name: /Connect to Console/i }));

    await waitFor(() => {
      expect(screen.getByText('42')).toBeTruthy();
    });
    expect(screen.getByRole('button', { name: /DLQ \(3\)/i })).toBeTruthy();

    fireEvent.click(screen.getByRole('button', { name: /DLQ \(3\)/i }));
    await waitFor(() => {
      expect(screen.getByText('order.paid')).toBeTruthy();
    });
    fireEvent.click(screen.getByRole('button', { name: /Replay DLQ/i }));

    await waitFor(() => {
      expect(screen.getByText(/Requeued 1 DLQ delivery/i)).toBeTruthy();
    });
    expect(replayBody).toMatchObject({ tenant_id: 't-1', limit: 100 });
    expect(fetchMock).toHaveBeenCalled();
  });

  it('hides admin-only controls for tenant API keys and scopes replay to the tenant', async () => {
    let replayBody: Record<string, unknown> | null = null;
    let tenantsRequested = false;
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input, init) => {
      const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
      if (url.endsWith('/v1/me')) {
        return jsonResponse({
          is_admin: false,
          scopes: ['read:deliveries'],
          tenant_id: 'tenant-9',
          chaos_enabled: false,
        });
      }
      if (url.endsWith('/v1/config')) {
        return jsonResponse({ jaeger_base_url: 'http://jaeger.test:16686' });
      }
      if (url.endsWith('/v1/stats')) {
        return jsonResponse({
          pending: 0,
          retry_scheduled: 0,
          delivered: 1,
          dlq: 1,
          outbox_unpublished: 0,
          redis_degraded: false,
        });
      }
      if (url.startsWith('/v1/endpoints')) {
        return jsonResponse({ items: [] });
      }
      if (url.startsWith('/v1/deliveries')) {
        return jsonResponse({ items: [] });
      }
      if (url.startsWith('/v1/dlq?')) {
        return jsonResponse({
          items: [
            {
              id: 'dlv-9',
              event_id: 'evt-9',
              endpoint_id: 'ep-9',
              endpoint_url: 'https://hooks.example.test/events',
              tenant_id: 'tenant-9',
              event_type: 'invoice.paid',
              idempotency_key: 'inv-9',
              status: 'DLQ',
              attempt_count: 5,
              last_error: 'HTTP 500',
              updated_at: new Date().toISOString(),
            },
          ],
        });
      }
      if (url.endsWith('/v1/tenants')) {
        tenantsRequested = true;
        return jsonResponse({ status: 403, code: 'FORBIDDEN', title: 'Forbidden' }, 403);
      }
      if (url.endsWith('/v1/dlq/replay')) {
        replayBody = JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>;
        return jsonResponse({ requeued_count: 1, replay_job_id: 'job-9' }, 202);
      }
      if (url.endsWith('/v1/stream/deliveries')) {
        return new Response(': connected\n\n', {
          status: 200,
          headers: { 'Content-Type': 'text/event-stream' },
        });
      }
      return jsonResponse({}, 404);
    });

    render(<App />);
    fireEvent.change(screen.getByPlaceholderText(/RELAY_ADMIN_TOKEN/i), {
      target: { value: 'rg_live_tenant_key_0123456789' },
    });
    fireEvent.click(screen.getByRole('button', { name: /Connect to Console/i }));

    await waitFor(() => {
      expect(screen.getByText('Tenant API key')).toBeTruthy();
    });
    expect(screen.queryByRole('button', { name: /Chaos Mock Sink/i })).toBeNull();
    expect(tenantsRequested).toBe(false);

    fireEvent.click(screen.getByRole('button', { name: /DLQ \(1\)/i }));
    await waitFor(() => {
      expect(screen.getByText('invoice.paid')).toBeTruthy();
    });
    fireEvent.click(screen.getByRole('button', { name: /Replay DLQ/i }));
    await waitFor(() => {
      expect(screen.getByText(/Requeued 1 DLQ delivery/i)).toBeTruthy();
    });
    expect(replayBody).toMatchObject({ tenant_id: 'tenant-9', limit: 100 });
  });
});
