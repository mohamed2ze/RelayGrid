import http from 'k6/http';
import { check, sleep } from 'k6';
import { Rate, Trend } from 'k6/metrics';

const BASE_URL = __ENV.RELAYGRID_URL || 'http://127.0.0.1:8080';
const INGEST_KEY = __ENV.RELAYGRID_INGEST_KEY || '';
const ADMIN_TOKEN = __ENV.RELAYGRID_ADMIN_TOKEN || '';
const EVENT_TYPE = __ENV.EVENT_TYPE || 'order.paid';
const MODE = (__ENV.K6_MODE || 'dispatch').toLowerCase();
const POLL_TIMEOUT_MS = Number(__ENV.DISPATCH_TIMEOUT_MS || 10000);
const DISPATCH_VUS = Number(__ENV.DISPATCH_VUS || 5);
const DISPATCH_ITERATIONS = Number(__ENV.DISPATCH_ITERATIONS || 100);
const CHAOS_VUS = Number(__ENV.CHAOS_VUS || 5);
const CHAOS_ITERATIONS = Number(__ENV.CHAOS_ITERATIONS || 20);

const dispatchLatency = new Trend('relaygrid_dispatch_latency_ms', true);
const acceptedRate = new Rate('relaygrid_event_accepted');
const dispatchedRate = new Rate('relaygrid_event_dispatched');

const thresholdSet = MODE === 'chaos'
  ? {
      relaygrid_event_accepted: ['rate>0.99'],
      http_req_failed: ['rate<0.02'],
    }
  : {
      relaygrid_dispatch_latency_ms: ['p(95)<=1000', 'p(99)<=2500'],
      relaygrid_event_accepted: ['rate>0.99'],
      relaygrid_event_dispatched: ['rate>0.98'],
      http_req_failed: ['rate<0.02'],
    };

export const options = {
  scenarios: MODE === 'chaos'
    ? {
        chaos_ingest: {
          executor: 'shared-iterations',
          vus: CHAOS_VUS,
          iterations: CHAOS_ITERATIONS,
          maxDuration: '45s',
        },
      }
    : {
        dispatch_probe: {
          executor: 'shared-iterations',
          vus: DISPATCH_VUS,
          iterations: DISPATCH_ITERATIONS,
          maxDuration: '90s',
        },
      },
  thresholds: thresholdSet,
};

function authHeaders(token) {
  return {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${token}`,
  };
}

export function setup() {
  if (!ADMIN_TOKEN) {
    return { initialMode: '200' };
  }
  const status = http.get(`${BASE_URL}/v1/chaos/status`, {
    headers: authHeaders(ADMIN_TOKEN),
  });
  let initialMode = '200';
  if (status.status === 200) {
    try {
      initialMode = status.json('mode') || '200';
    } catch (_) {
      initialMode = '200';
    }
  }
  if (MODE === 'chaos') {
    const set = http.post(
      `${BASE_URL}/v1/chaos/mode`,
      JSON.stringify({ mode: '503', delay_ms: 3000 }),
      { headers: authHeaders(ADMIN_TOKEN) },
    );
    check(set, {
      'chaos mode set to 503': (r) => r.status === 200 && r.json('mode') === '503',
    });
  }
  return { initialMode };
}

export function teardown(data) {
  if (MODE !== 'chaos' || !ADMIN_TOKEN) {
    return;
  }
  // Always restore the sink even if thresholds failed during the scenario.
  http.post(
    `${BASE_URL}/v1/chaos/mode`,
    JSON.stringify({ mode: data.initialMode || '200' }),
    { headers: authHeaders(ADMIN_TOKEN) },
  );
}

function publishEvent() {
  const idemKey = `k6-${MODE}-${__VU}-${__ITER}-${Date.now()}`;
  const payload = JSON.stringify({
    event_type: EVENT_TYPE,
    payload: {
      order_id: idemKey,
      amount_cents: 4990,
      currency: 'USD',
      sent_at_ms: Date.now(),
    },
  });
  return {
    idemKey,
    response: http.post(`${BASE_URL}/v1/events`, payload, {
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${INGEST_KEY}`,
        'Idempotency-Key': idemKey,
      },
    }),
  };
}

export default function () {
  const startedAt = Date.now();
  const { response } = publishEvent();
  const accepted = check(response, {
    'event accepted': (r) => r.status === 202 || r.status === 200,
  });
  acceptedRate.add(accepted);

  if (MODE === 'chaos') {
    // Sink is intentionally returning 503 in setup(); retry/backoff/circuit paths run
    // while teardown restores the original mode.
    sleep(0.1);
    return;
  }

  if (!accepted || !ADMIN_TOKEN) {
    dispatchedRate.add(false);
    return;
  }

  let eventId = '';
  try {
    eventId = response.json('event_id') || '';
  } catch (_) {
    eventId = '';
  }
  if (!eventId) {
    dispatchedRate.add(false);
    return;
  }

  const deadline = Date.now() + POLL_TIMEOUT_MS;
  let receivedAt = '';
  while (Date.now() < deadline) {
    const status = http.get(`${BASE_URL}/v1/chaos/status`, {
      headers: authHeaders(ADMIN_TOKEN),
      tags: { name: 'poll_chaos_status' },
    });
    if (status.status === 200) {
      try {
        const events = status.json('events') || [];
        const match = events.find((ev) => ev.event_id === eventId);
        if (match && match.received_at) {
          receivedAt = match.received_at;
          break;
        }
      } catch (_) {
        // Ignore transient decode errors and retry until the deadline.
      }
    }
    sleep(0.05);
  }

  const dispatched = check(receivedAt, {
    'event delivered to mock-sink before deadline': (value) => Boolean(value),
  });
  dispatchedRate.add(dispatched);
  if (receivedAt) {
    const latencyMs = Math.max(0, Date.parse(receivedAt) - startedAt);
    if (Number.isFinite(latencyMs)) {
      dispatchLatency.add(latencyMs);
    }
  }
  sleep(0.05);
}
