import http from 'k6/http';
import { check } from 'k6';

const BASE_URL = __ENV.RELAYGRID_URL || 'http://127.0.0.1:8080';
const API_KEY = __ENV.RELAYGRID_INGEST_KEY || '';
const EVENT_TYPE = __ENV.EVENT_TYPE || 'order.paid';

export const options = {
  scenarios: {
    ingest_load: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.TARGET_RPS || 1000),
      timeUnit: '1s',
      duration: __ENV.DURATION || '20s',
      preAllocatedVUs: 100,
      maxVUs: 400,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.005'],
    http_req_duration: ['p(95)<=15', 'p(99)<=30'],
  },
};

export default function () {
  const idemKey = `k6-${__VU}-${__ITER}-${Date.now()}`;
  const payload = JSON.stringify({
    event_type: EVENT_TYPE,
    payload: {
      order_id: idemKey,
      amount_cents: 4990,
      currency: 'USD',
      sent_at_ms: Date.now(),
    },
  });
  const res = http.post(`${BASE_URL}/v1/events`, payload, {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${API_KEY}`,
      'Idempotency-Key': idemKey,
    },
  });
  check(res, {
    'status is 202': (r) => r.status === 202,
  });
}
