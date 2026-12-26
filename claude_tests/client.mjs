// Shared HTTP client. If your request/response shapes differ, change them HERE only.
import { createHmac, randomUUID } from 'node:crypto';

const BASE = (process.env.BASE_URL ?? 'http://localhost:3000').replace(/\/$/, '');
const SECRET = process.env.PAYMENT_WEBHOOK_SECRET ?? 'whsec_aiopen_r2_test';

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
export const ok = (res) => res.status >= 200 && res.status < 300;
export function must(res, what) {
  if (!ok(res)) throw new Error(`${what}: ${res.status} ${JSON.stringify(res.body)}`);
  return res;
}

// Non-2xx responses counted by endpoint (status 0 = network error or timeout).
export const failures = new Map();

export async function api(method, path, { token, body, raw, headers = {} } = {}) {
  let status = 0;
  let data;
  try {
    const res = await fetch(BASE + path, {
      method,
      headers: {
        ...(body || raw ? { 'content-type': 'application/json' } : {}),
        ...(token ? { authorization: `Bearer ${token}` } : {}),
        ...headers,
      },
      body: raw ?? (body ? JSON.stringify(body) : undefined),
      signal: AbortSignal.timeout(15_000),
    });
    status = res.status;
    const text = await res.text();
    try { data = JSON.parse(text); } catch { data = text; }
  } catch (err) {
    data = String(err.cause?.code ?? err.message);
  }
  if (status < 200 || status >= 300) {
    const key = `${method} ${path.replace(/\/[^/]*\d[^/]*/g, '/:id')} -> ${status}`;
    failures.set(key, (failures.get(key) ?? 0) + 1);
  }
  return { status, body: data };
}

export async function createActors({ riders, restaurants = 1, customers = 1, near, capacity = 2 }) {
  const res = await api('POST', '/api/eval/actors', {
    body: { riders, restaurants, customers, near, rider_capacity: capacity },
  });
  return must(res, 'POST /api/eval/actors (is the eval flag on?)').body;
}

// EDIT ME: this body is the part most likely to differ in your server.
const orderBody = (restaurant) => ({
  restaurant_id: restaurant.id,
  items: [{ name: 'Paneer Roll', qty: 1, price: 249 }],
});

export const createOrder = (customer, restaurant, key = randomUUID()) =>
  api('POST', '/api/orders', {
    token: customer.token,
    body: orderBody(restaurant),
    headers: { 'idempotency-key': key },
  });

export const orderInfo = (body) => body.order ?? body; // needs { id, total, status }

export function paymentEvent(orderId, amount) {
  const raw = JSON.stringify({
    id: `evt-${randomUUID()}`,
    type: 'payment.succeeded',
    data: { order_id: orderId, amount },
  });
  const t = Math.floor(Date.now() / 1000);
  const v1 = createHmac('sha256', SECRET).update(`${t}.${raw}`).digest('hex');
  return { raw, headers: { 'x-signature': `t=${t},v1=${v1}` } };
}
export const sendPayment = (event) => api('POST', '/api/payments/webhook', event);

export const setStatus = (actor, orderId, status) =>
  api('POST', `/api/orders/${orderId}/status`, { token: actor.token, body: { status } });
export const getOrder = (actor, orderId) =>
  api('GET', `/api/orders/${orderId}`, { token: actor.token });
export const ping = (rider, pos) =>
  api('POST', `/api/riders/${rider.id}/location`, { token: rider.token, body: pos });

export async function getOffers(rider) {
  const res = await api('GET', `/api/riders/${rider.id}/offers`, { token: rider.token });
  return (res.body?.offers ?? []).map((o) => ({ ...o, offer_id: o.offer_id ?? o.id }));
}
export const respond = (rider, offerId, action = 'accept') =>
  api('POST', `/api/riders/${rider.id}/offers/${offerId}/${action}`, { token: rider.token });
