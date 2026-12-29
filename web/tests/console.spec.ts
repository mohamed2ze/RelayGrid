import { expect, test } from '@playwright/test';

test('console renders endpoint creation, live SSE tail update, chaos toggle, and DLQ replay without console errors', async ({
  page,
}) => {
  const consoleErrors: string[] = [];
  page.on('console', (msg) => {
    if (msg.type() === 'error') consoleErrors.push(msg.text());
  });
  page.on('pageerror', (err) => consoleErrors.push(err.message));

  let mode = '200';
  let dlqItems = [
    {
      id: 'dlv-e2e-1',
      event_id: 'evt-e2e-1',
      endpoint_id: 'ep-e2e-1',
      endpoint_url: 'http://mock-sink:9090/webhook',
      tenant_id: 't-e2e-1',
      event_type: 'order.paid',
      idempotency_key: 'ord-e2e-1',
      status: 'DLQ',
      attempt_count: 5,
      last_error: 'HTTP 503',
      updated_at: new Date().toISOString(),
    },
  ];
  const endpoints = [
    {
      id: 'ep-e2e-1',
      tenant_id: 't-e2e-1',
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
  ];

  let replayBody: Record<string, unknown> | null = null;

  // If running against a real live server (E2E_BASE_URL), skip stub interception.
  if (!process.env.E2E_BASE_URL) {
    await page.route('**/v1/**', async (route) => {
      const url = new URL(route.request().url());
      if (url.pathname === '/v1/me') {
        return route.fulfill({
          json: { is_admin: true, scopes: ['admin'], tenant_id: '', chaos_enabled: true },
        });
      }
      if (url.pathname === '/v1/config') {
        return route.fulfill({ json: { jaeger_base_url: 'http://jaeger.e2e.test:16686' } });
      }
      if (url.pathname === '/v1/stats') {
        return route.fulfill({
          json: {
            pending: 0,
            retry_scheduled: 1,
            delivered: 12,
            dlq: dlqItems.length,
            outbox_unpublished: 0,
            redis_degraded: false,
          },
        });
      }
      if (url.pathname === '/v1/tenants') {
        return route.fulfill({
          json: { items: [{ id: 't-e2e-1', name: 'acme-shop', status: 'ACTIVE', created_at: new Date().toISOString() }] },
        });
      }
      if (url.pathname === '/v1/endpoints' && route.request().method() === 'GET') {
        return route.fulfill({ json: { items: endpoints } });
      }
      if (url.pathname === '/v1/endpoints' && route.request().method() === 'POST') {
        const body = route.request().postDataJSON() as Record<string, unknown>;
        const created = {
          id: 'ep-e2e-2',
          tenant_id: 't-e2e-1',
          url: String(body.url),
          event_types: body.event_types as string[],
          status: 'ACTIVE',
          max_rps: Number(body.max_rps),
          max_concurrency: Number(body.max_concurrency),
          max_attempts: Number(body.max_attempts),
          created_at: new Date().toISOString(),
          updated_at: new Date().toISOString(),
          circuit: { state: 'CLOSED', failures: 0 },
          signing_secret: 'whsec_test_secret_once',
        };
        endpoints.push(created);
        return route.fulfill({ status: 201, json: created });
      }
      if (url.pathname === '/v1/deliveries') {
        return route.fulfill({ json: { items: [] } });
      }
      if (url.pathname === '/v1/dlq') {
        return route.fulfill({ json: { items: dlqItems } });
      }
      if (url.pathname === '/v1/dlq/replay') {
        replayBody = route.request().postDataJSON() as Record<string, unknown>;
        const count = dlqItems.length;
        dlqItems = [];
        return route.fulfill({ status: 202, json: { requeued_count: count, replay_job_id: 'job-e2e-1' } });
      }
      if (url.pathname === '/v1/chaos/status') {
        return route.fulfill({ json: { mode, delay_ms: 3000, total_counter: 5, events: [] } });
      }
      if (url.pathname === '/v1/chaos/mode') {
        mode = String((route.request().postDataJSON() as { mode: string }).mode);
        return route.fulfill({ json: { mode, delay_ms: 3000 } });
      }
      if (url.pathname === '/v1/stream/deliveries') {
        const frame = `event: delivery_update\ndata: ${JSON.stringify({
          delivery_id: 'dlv-sse-1',
          event_id: 'evt-sse-1',
          endpoint_id: 'ep-e2e-1',
          tenant_id: 't-e2e-1',
          event_type: 'order.paid',
          status: 'DELIVERED',
          attempt: 1,
          http_status: 200,
          latency_ms: 18,
          trace_id: '4bf92f3577b34da6a3ce929d0e0e4736',
          ts: new Date().toISOString(),
        })}\n\n`;
        return route.fulfill({
          status: 200,
          contentType: 'text/event-stream',
          body: frame,
        });
      }
      return route.fulfill({ status: 404, json: { status: 404, code: 'NOT_FOUND', title: 'Not found' } });
    });
  }

  await page.goto('/');
  await page.getByPlaceholder(/RELAY_ADMIN_TOKEN/i).fill(process.env.E2E_TOKEN ?? 'dev-admin-token-change-me-0123456');
  await page.getByRole('button', { name: /Connect to Console/i }).click();

  await expect(page.getByText('RelayGrid Operator Console')).toBeVisible();
  if (!process.env.E2E_BASE_URL) {
    await expect(page.getByText('order.paid').first()).toBeVisible();
    await expect(page.getByText('18ms')).toBeVisible();

    // Endpoint creation shows one-time signing secret
    await page.getByRole('button', { name: /Endpoints & Circuits/i }).click();
    await page.getByRole('button', { name: /Create Endpoint/i }).click();
    await expect(page.getByText('whsec_test_secret_once')).toBeVisible();

    // Chaos toggle
    await page.getByRole('button', { name: /Chaos Mock Sink/i }).click();
    await page.getByRole('button', { name: /503 Failing/i }).click();
    await expect(page.getByText(/switched to mode 503/i)).toBeVisible();

    // DLQ Replay
    await page.getByRole('button', { name: /DLQ \(1\)/i }).click();
    await page.getByRole('button', { name: /Replay DLQ/i }).click();
    await expect(page.getByText(/Requeued 1 DLQ delivery/i)).toBeVisible();
    await expect(page.getByText(/Dead-letter queue is empty/i)).toBeVisible();
    expect(replayBody).toMatchObject({ tenant_id: 't-e2e-1', limit: 100 });
  }

  expect(consoleErrors).toEqual([]);
});
