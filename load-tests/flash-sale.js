import http from 'k6/http';
import crypto from 'k6/crypto';
import encoding from 'k6/encoding';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const STORE_ID = __ENV.STORE_ID || 'k6-store';
const PRODUCT_ID = __ENV.PRODUCT_ID || 'k6-flash-sku';
const STOCK = parseInt(__ENV.STOCK || '100', 10);
const USERS = parseInt(__ENV.USERS || '50', 10);
const SCENARIO = __ENV.SCENARIO || 'mixed';
const WEBHOOK_SECRET = __ENV.PAYMENT_WEBHOOK_SECRET || 'dev-only-webhook-secret';

const reserveSuccess = new Counter('blinkut_k6_reserve_success');
const reserveConflict = new Counter('blinkut_k6_reserve_conflict');
const rateLimited429 = new Counter('blinkut_k6_rate_limited_429');
const serverErrors5xx = new Counter('blinkut_k6_server_errors_5xx');
const checkoutConfirmed = new Counter('blinkut_k6_checkout_confirmed');
const checkoutFailed = new Counter('blinkut_k6_checkout_failed');
const reserveLatency = new Trend('blinkut_k6_reserve_latency_ms');
const checkoutLatency = new Trend('blinkut_k6_checkout_latency_ms');
const httpErrorRate = new Rate('blinkut_k6_unexpected_error_rate');

function buildScenarios() {
  const vus = parseInt(__ENV.VUS || '20', 10);
  const duration = __ENV.DURATION || '15s';

  switch (SCENARIO) {
    case 'baseline':
      return {
        baseline: { executor: 'constant-vus', vus: Math.min(vus, 5), duration },
      };
    case 'spike':
      return {
        spike: {
          executor: 'ramping-vus',
          startVUs: 1,
          stages: [
            { duration: '3s', target: vus * 2 },
            { duration: '8s', target: vus * 2 },
            { duration: '4s', target: 0 },
          ],
        },
      };
    case 'contended':
      return {
        contended: { executor: 'shared-iterations', vus, iterations: STOCK * 3, maxDuration: '30s' },
      };
    case 'checkout':
      return {
        checkout: { executor: 'constant-vus', vus, duration },
      };
    case 'mixed':
    default:
      return {
        mixed: { executor: 'constant-vus', vus, duration },
      };
  }
}

export const options = {
  scenarios: buildScenarios(),
};

export function setup() {
  const res = http.post(
    `${BASE_URL}/api/eval/setup`,
    JSON.stringify({
      store_id: STORE_ID,
      product_id: PRODUCT_ID,
      stock: STOCK,
      users: USERS,
    }),
    { headers: { 'Content-Type': 'application/json' } }
  );
  check(res, { 'eval/setup 200': (r) => r.status === 200 });
  const body = res.json();
  return { users: body.users };
}

function signWebhook(rawBody) {
  const ts = Math.floor(Date.now() / 1000);
  const sig = crypto.hmac('sha256', WEBHOOK_SECRET, `${ts}.${rawBody}`, 'hex');
  return `t=${ts},v1=${sig}`;
}

export default function (data) {
  const user = data.users[(__VU + __ITER) % data.users.length];
  const authHeaders = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${user.token}`,
  };

  if (SCENARIO === 'mixed' && __ITER % 3 === 0) {
    const catRes = http.get(`${BASE_URL}/api/stores/${STORE_ID}/products`);
    if (catRes.status === 429) rateLimited429.add(1);
    if (catRes.status >= 500) {
      serverErrors5xx.add(1);
      httpErrorRate.add(1);
    } else {
      httpErrorRate.add(0);
    }
    check(catRes, { 'catalog 200 or 429': (r) => r.status === 200 || r.status === 429 });
    if (SCENARIO === 'baseline') sleep(0.1);
    return;
  }

  const resResp = http.post(
    `${BASE_URL}/api/cart/reserve`,
    JSON.stringify({ store_id: STORE_ID, product_id: PRODUCT_ID, qty: 1 }),
    { headers: authHeaders }
  );
  reserveLatency.add(resResp.timings.duration);

  if (resResp.status === 429) {
    rateLimited429.add(1);
    httpErrorRate.add(0);
    return;
  }
  if (resResp.status === 409) {
    reserveConflict.add(1);
    httpErrorRate.add(0);
    return;
  }
  if (resResp.status >= 500) {
    serverErrors5xx.add(1);
    httpErrorRate.add(1);
    return;
  }
  if (resResp.status !== 200) {
    httpErrorRate.add(1);
    return;
  }

  reserveSuccess.add(1);
  httpErrorRate.add(0);
  const reservationId = resResp.json('reservation_id');

  if (SCENARIO === 'contended') {
    return;
  }

  const idempKey = `k6-${user.id}-${__VU}-${__ITER}-${Date.now()}`;
  const chkResp = http.post(
    `${BASE_URL}/api/checkout`,
    JSON.stringify({ reservation_id: reservationId }),
    {
      headers: {
        ...authHeaders,
        'Idempotency-Key': idempKey,
      },
    }
  );
  checkoutLatency.add(chkResp.timings.duration);

  if (chkResp.status === 429) {
    rateLimited429.add(1);
    return;
  }
  if (chkResp.status !== 200) {
    if (chkResp.status >= 500) serverErrors5xx.add(1);
    checkoutFailed.add(1);
    return;
  }

  const orderId = chkResp.json('order_id');
  const providerRef = chkResp.json('payment_ref');
  const webhookBody = JSON.stringify({
    event_id: `k6-evt-${orderId}`,
    event_type: 'PAYMENT_WEBHOOK',
    order_id: orderId,
    provider_ref: providerRef,
    status: 'SUCCEEDED',
  });

  const whResp = http.post(`${BASE_URL}/api/payments/webhook`, webhookBody, {
    headers: {
      'Content-Type': 'application/json',
      'X-Signature': signWebhook(webhookBody),
    },
  });
  if (whResp.status !== 200) {
    checkoutFailed.add(1);
    return;
  }

  const orderResp = http.get(`${BASE_URL}/api/orders/${orderId}`, { headers: authHeaders });
  if (orderResp.status === 200 && orderResp.json('status') === 'CONFIRMED') {
    checkoutConfirmed.add(1);
  } else {
    checkoutFailed.add(1);
  }
}
