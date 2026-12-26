// G1: dispatch race tests, black-box over HTTP. Run: node --test dispatch-races.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  sleep, ok, must, createActors, createOrder, orderInfo, paymentEvent, sendPayment,
  setStatus, ping, getOffers, respond,
} from './client.mjs';

const OFFER_S = Number(process.env.OFFER_SECONDS ?? 30);

// Each scenario gets its own patch of map, ~55 km apart, so riders are never shared.
const base = { lat: 9 + Math.random() * 10, lng: 74 + Math.random() * 8 };
let cell = 0;

async function world(t, { riders, orders = 1, capacity = 2 }) {
  const near = { lat: base.lat + 0.5 * cell++, lng: base.lng };
  const a = await createActors({ riders, near, capacity });
  const beat = () => Promise.all(
    a.riders.map((r, i) => ping(r, { lat: near.lat + i * 0.0002, lng: near.lng })));
  await beat();
  const timer = setInterval(beat, 5000); // keep riders "online" during long waits
  t.after(() => clearInterval(timer));

  const customer = a.customers[0];
  const restaurant = a.restaurants[0];
  const list = [];
  for (let i = 0; i < orders; i++) {
    const made = orderInfo(must(await createOrder(customer, restaurant), 'create order').body);
    must(await sendPayment(paymentEvent(made.id, made.total)), 'payment webhook');
    list.push({ id: made.id, restaurant });
  }
  return { riders: a.riders, orders: list, customer, restaurant };
}

async function makeReady({ id, restaurant }) {
  for (const s of ['ACCEPTED', 'READY']) must(await setStatus(restaurant, id, s), s);
}

// Poll every rider until at least one holds a matching offer.
async function waitForOffers(riders, match, seconds = 15) {
  const deadline = Date.now() + seconds * 1000;
  while (Date.now() < deadline) {
    const found = await Promise.all(riders.map(async (rider) =>
      (await getOffers(rider)).filter(match).map((offer) => ({ rider, offer }))));
    if (found.flat().length) return found.flat();
    await sleep(300);
  }
  return [];
}
const forOrder = (order) => (offer) => offer.order_id === order.id;

const noServerErrors = (results) => assert.deepEqual(
  results.filter((r) => r.status === 0 || r.status >= 500), [], 'server or network errors');

test('10 concurrent accepts of one offer use one capacity slot', async (t) => {
  const { riders, orders: [a, b] } = await world(t, { riders: 1, orders: 2 });
  await makeReady(a);
  const [held] = await waitForOffers(riders, forOrder(a));
  assert.ok(held, 'no offer for the first order');

  const results = await Promise.all(
    Array.from({ length: 10 }, () => respond(held.rider, held.offer.offer_id)));
  noServerErrors(results);
  assert.ok(results.some(ok), 'no accept succeeded');

  await makeReady(b);
  const [second] = await waitForOffers(riders, forOrder(b));
  assert.ok(second, 'no second offer: was the first order counted more than once?');
  assert.ok(ok(await respond(second.rider, second.offer.offer_id)), 'second slot refused');
});

test('only the offered rider can win the offer', async (t) => {
  const { riders, orders: [order] } = await world(t, { riders: 6 });
  await makeReady(order);
  const [held] = await waitForOffers(riders, forOrder(order));
  assert.ok(held, 'no offer');

  const others = riders.filter((r) => r.id !== held.rider.id);
  const results = await Promise.all(
    [held.rider, ...others].map((r) => respond(r, held.offer.offer_id)));
  noServerErrors(results);
  assert.ok(ok(results[0]), `offered rider got ${results[0].status}`);
  assert.equal(results.slice(1).filter(ok).length, 0, 'another rider took the offer');
});

test('repeated webhook and concurrent READY never assign an order twice', async (t) => {
  const { riders, customer, restaurant } = await world(t, { riders: 5, orders: 0 });
  const order = orderInfo(must(await createOrder(customer, restaurant), 'create order').body);

  const event = paymentEvent(order.id, order.total);
  noServerErrors(await Promise.all(Array.from({ length: 10 }, () => sendPayment(event))));
  must(await setStatus(restaurant, order.id, 'ACCEPTED'), 'ACCEPTED');
  const ready = await Promise.all(
    Array.from({ length: 5 }, () => setStatus(restaurant, order.id, 'READY')));
  noServerErrors(ready);
  assert.ok(ready.some(ok), 'no READY call succeeded');

  const holders = await waitForOffers(riders, forOrder(order));
  assert.ok(holders.length, 'no offer');
  const results = await Promise.all(
    holders.map(({ rider, offer }) => respond(rider, offer.offer_id)));
  noServerErrors(results);
  assert.equal(results.filter(ok).length, 1, 'order must have exactly one rider');
  assert.deepEqual(await waitForOffers(riders, forOrder(order), 5), [], 'offered again');
});

test('8 simultaneous orders fill 2 riders to capacity 2 and no further', async (t) => {
  const { riders, orders } = await world(t, { riders: 2, orders: 8 });
  await Promise.all(orders.map(makeReady));

  const held = new Map(riders.map((r) => [r.id, new Set()]));
  const winners = new Map();
  const end = Date.now() + 15_000; // keep accepting after riders are full
  while (Date.now() < end) {
    const open = await waitForOffers(riders, () => true, 1);
    const results = await Promise.all(open.map(async ({ rider, offer }) =>
      ({ rider, offer, res: await respond(rider, offer.offer_id) })));
    noServerErrors(results.map((r) => r.res));
    for (const { rider, offer, res } of results) {
      if (!ok(res)) continue;
      held.get(rider.id).add(offer.order_id);
      winners.set(offer.order_id, (winners.get(offer.order_id) ?? new Set()).add(rider.id));
    }
    await sleep(200);
  }
  for (const [orderId, set] of winners) assert.equal(set.size, 1, `${orderId} has 2 riders`);
  for (const [riderId, set] of held) assert.equal(set.size, 2, `rider ${riderId} holds ${set.size}`);
});

test('late accept of an expired offer loses to the next rider',
  { timeout: (OFFER_S + 45) * 1000 }, async (t) => {
    const { riders, orders: [order] } = await world(t, { riders: 2 });
    await makeReady(order);
    const [first] = await waitForOffers(riders, forOrder(order));
    assert.ok(first, 'no offer');

    await sleep((OFFER_S + 1) * 1000);
    const [next] = await waitForOffers(riders,
      (o) => o.order_id === order.id && o.offer_id !== first.offer.offer_id);
    assert.ok(next, 'not re-offered after expiry');

    const [late, fresh] = await Promise.all([
      respond(first.rider, first.offer.offer_id),
      respond(next.rider, next.offer.offer_id),
    ]);
    noServerErrors([late, fresh]);
    assert.ok(!ok(late), 'expired offer was accepted');
    assert.ok(ok(fresh), `new offer refused: ${fresh.status}`);
  });

// Reject may not be in your brief, so this only runs with HAS_REJECT=1.
test('accept racing reject leaves exactly one outcome',
  { skip: !process.env.HAS_REJECT && 'set HAS_REJECT=1 if you have a reject route' },
  async (t) => {
    for (let round = 0; round < 3; round++) {
      const { riders, orders: [order] } = await world(t, { riders: 2 });
      await makeReady(order);
      const [held] = await waitForOffers(riders, forOrder(order));
      assert.ok(held, 'no offer');

      const [accept, reject] = await Promise.all(['accept', 'reject']
        .map((action) => respond(held.rider, held.offer.offer_id, action)));
      noServerErrors([accept, reject]);

      const next = await waitForOffers(riders, forOrder(order), 5);
      if (ok(accept)) {
        assert.deepEqual(next, [], 'accepted AND offered again');
      } else {
        assert.ok(next.length, 'rejected but never offered again');
        assert.ok(ok(await respond(next[0].rider, next[0].offer.offer_id)));
      }
    }
  });
