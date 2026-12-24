import http from 'k6/http';
import exec from 'k6/execution';
import { check } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

const base = __ENV.BASE_URL || 'http://127.0.0.1:8088';
const stock = Number(__ENV.STOCK || 600);
const rate = Number(__ENV.RATE || 3500);
const durationSeconds = Number(__ENV.DURATION_SECONDS || 12);
const users = Number(__ENV.USERS || 600);
const vus = Number(__ENV.VUS || 120);
const checkingOut = __ENV.CHECKOUT === 'true';
const admitted = new Counter('reservations_accepted');
const soldOut = new Counter('sold_out');
const shed = new Counter('requests_shed');
const failed = new Rate('unexpected_errors');
const latency = new Trend('reserve_latency', true);
const orderAccepted = new Counter('checkout_accepted');
const checkoutLatency = new Trend('checkout_latency', true);
const reserveStatuses = http.expectedStatuses(200, 201, 409, 429);
const orderStatuses = http.expectedStatuses(200, 201, 202, 429);

export const options = {
  scenarios: {
    flash_sale: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: `${durationSeconds}s`,
      preAllocatedVUs: vus,
      maxVUs: vus,
      gracefulStop: '5s',
    },
  },
  setupTimeout: '45s',
  thresholds: {
    unexpected_errors: ['rate<0.01'],
    reserve_latency: ['p(95)<500'],
    dropped_iterations: ['count==0'],
    ...(!checkingOut ? { reservations_accepted: [`count<=${stock}`, 'count>0'] } : {}),
  },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

export function setup() {
  const store = __ENV.STORE_ID || `k6-${Date.now()}`;
  const product = 'festival-hot-item';
  const response = http.post(`${base}/api/eval/setup`, JSON.stringify({
    store_id: store, product_id: product, stock, users,
  }), { headers: { 'Content-Type': 'application/json' }, timeout: '15s' });
  if (response.status !== 200) throw new Error(`Setup returned ${response.status}: ${response.body}`);
  return { store, product, users: response.json('users') };
}

export default function (data) {
  const iteration = exec.scenario.iterationInTest;
  const user = data.users[iteration % data.users.length];
  const headers = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${user.token}`,
  };
  const response = http.post(`${base}/api/cart/reserve`, JSON.stringify({
    store_id: data.store, product_id: data.product, qty: 1,
  }), { headers, timeout: '2s', responseCallback: reserveStatuses });
  latency.add(response.timings.duration);
  const accepted = (response.status === 200 || response.status === 201) &&
    typeof response.json('reservation_id') === 'string';
  const rejected = response.status === 409;
  const delayed = response.status === 429 && response.headers['Retry-After'] !== undefined;
  admitted.add(accepted ? 1 : 0);
  soldOut.add(rejected ? 1 : 0);
  shed.add(delayed ? 1 : 0);
  failed.add(!accepted && !rejected && !delayed);
  check(response, { 'valid reserve outcome': () => accepted || rejected || delayed });
  if (!accepted || !checkingOut) return;
  const placed = http.post(`${base}/api/checkout`, JSON.stringify({
    reservation_id: response.json('reservation_id'),
  }), {
    headers: { ...headers, 'Idempotency-Key': `k6-${iteration}` },
    timeout: '2s',
    responseCallback: orderStatuses,
  });
  const orderOK = [200, 201, 202].includes(placed.status) && typeof placed.json('id') === 'string';
  orderAccepted.add(orderOK ? 1 : 0);
  checkoutLatency.add(placed.timings.duration);
  failed.add(!orderOK && !(placed.status === 429 && placed.headers['Retry-After'] !== undefined));
}

export function handleSummary(data) {
  const metric = (name, field) => data.metrics[name]?.values?.[field] ?? 0;
  const passed = metric('reservations_accepted', 'count');
  const result = {
    target: base,
    store_id: __ENV.STORE_ID || null,
    target_reserve_rps: rate,
    seconds: durationSeconds,
    checkout_enabled: checkingOut,
    stock,
    reserve_requests: metric('iterations', 'count'),
    reserve_requests_per_second: metric('iterations', 'rate'),
    http_requests_per_second: metric('http_reqs', 'rate'),
    reserve_p95_ms: metric('reserve_latency', 'p(95)'),
    reserve_p99_ms: metric('reserve_latency', 'p(99)'),
    unexpected_error_rate: metric('unexpected_errors', 'rate'),
    reservations_accepted: passed,
    sold_out: metric('sold_out', 'count'),
    shed_with_retry_after: metric('requests_shed', 'count'),
    dropped_iterations: metric('dropped_iterations', 'count'),
    oversell_count: checkingOut ? null : Math.max(0, passed - stock),
    checkout_accepted: metric('checkout_accepted', 'count'),
    checkout_p95_ms: metric('checkout_latency', 'p(95)'),
    thresholds: Object.fromEntries(Object.entries(data.metrics)
      .filter(([, m]) => m.thresholds)
      .map(([name, m]) => [name, m.thresholds])),
  };
  const output = JSON.stringify(result, null, 2) + '\n';
  return { stdout: output, [__ENV.SUMMARY_PATH || 'flash-sale-summary.json']: output };
}
