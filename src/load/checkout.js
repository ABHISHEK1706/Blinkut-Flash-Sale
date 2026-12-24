import http from 'k6/http';
import exec from 'k6/execution';
import { sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

const base = __ENV.BASE_URL || 'http://127.0.0.1:8088';
const store = __ENV.STORE_ID || `checkout-k6-${Date.now()}`;
const cohort = Number(__ENV.COHORT || 480);
const rate = Number(__ENV.RATE || 3200);
const seconds = Number(__ENV.DURATION_SECONDS || 12);
const vus = Number(__ENV.VUS || 400);
const serverErrors = new Rate('checkout_unexpected_errors');
const checkoutLatency = new Trend('place_order_latency', true);
const accepted = new Counter('order_responses');
const throttled = new Counter('order_throttled');
const ok = http.expectedStatuses(202, 429);

export const options = {
  scenarios: { checkout_retries: {
    executor: 'constant-arrival-rate', rate, timeUnit: '1s', duration: `${seconds}s`,
    preAllocatedVUs: vus, maxVUs: vus,
  } },
  setupTimeout: '60s',
  summaryTrendStats: ['avg', 'p(95)', 'p(99)', 'max'],
  thresholds: {
    checkout_unexpected_errors: ['rate<0.01'],
    place_order_latency: ['p(95)<500'],
    dropped_iterations: ['count==0'],
    order_responses: ['count>0'],
  },
};

function auth(token) {
  return { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' };
}

export function setup() {
  const product = 'festival-hot-item';
  const seed = http.post(`${base}/api/eval/setup`, JSON.stringify({
    store_id: store, product_id: product, stock: cohort, users: cohort,
  }), { headers: { 'Content-Type': 'application/json' } });
  if (seed.status !== 200) throw new Error(`Seed failed: ${seed.status}`);
  const users = seed.json('users');
  const data = [];
  for (let offset = 0; offset < users.length; offset += 16) {
    const group = users.slice(offset, offset + 16);
    const reservation = JSON.stringify({ store_id: store, product_id: product, qty: 1 });
    const results = http.batch(group.map(user => [
      'POST', `${base}/api/cart/reserve`, reservation, { headers: auth(user.token) },
    ]));
    results.forEach((response, index) => {
      if (response.status !== 201) throw new Error(`Reserve failed: ${response.status}`);
      data.push({ id: group[index].id, token: group[index].token, reservation: response.json('reservation_id') });
    });
  }
  return data;
}

export default function (data) {
  const user = data[exec.scenario.iterationInTest % data.length];
  const response = http.post(`${base}/api/checkout`, JSON.stringify({ reservation_id: user.reservation }), {
    headers: { ...auth(user.token), 'Idempotency-Key': `load-order-${user.id}` },
    responseCallback: ok,
    timeout: '3s',
  });
  const success = response.status === 202 && typeof response.json('id') === 'string';
  const shed = response.status === 429 && response.headers['Retry-After'] !== undefined;
  serverErrors.add(!success && !shed);
  checkoutLatency.add(response.timings.duration);
  accepted.add(success ? 1 : 0);
  throttled.add(shed ? 1 : 0);
}

export function teardown() {
  // Time for delayed webhooks and saga settlement before the separate database audit.
  // With EVAL_ENABLED the mock provider waits up to 10 s, so allow for that.
  sleep(Number(__ENV.SETTLE_SECONDS || 12));
}

export function handleSummary(data) {
  const metric = (name, field) => data.metrics[name]?.values?.[field] ?? 0;
  const calls = metric('iterations', 'count');
  const result = {
    target: base,
    store_id: __ENV.STORE_ID || null,
    reservation_cohort: cohort,
    target_checkout_rps: rate,
    seconds,
    checkout_requests: calls,
    checkout_requests_per_scheduled_second: calls / seconds,
    checkout_p95_ms: metric('place_order_latency', 'p(95)'),
    checkout_p99_ms: metric('place_order_latency', 'p(99)'),
    unexpected_error_rate: metric('checkout_unexpected_errors', 'rate'),
    order_responses_including_retries: metric('order_responses', 'count'),
    controlled_429s: metric('order_throttled', 'count'),
    dropped_iterations: metric('dropped_iterations', 'count'),
    thresholds: Object.fromEntries(Object.entries(data.metrics)
      .filter(([, entry]) => entry.thresholds)
      .map(([name, entry]) => [name, entry.thresholds])),
  };
  const output = JSON.stringify(result, null, 2) + '\n';
  return { stdout: output, [__ENV.SUMMARY_PATH || 'checkout-summary.json']: output };
}
