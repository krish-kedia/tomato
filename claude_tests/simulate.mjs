// G2: 200 orders and 100 moving riders over HTTP. Run: node simulate.mjs
import { randomUUID } from 'node:crypto';
import {
  sleep, ok, must, failures, createActors, createOrder, orderInfo, paymentEvent,
  sendPayment, setStatus, getOrder, ping, getOffers, respond,
} from './client.mjs';

const env = (name, fallback) => Number(process.env[name] ?? fallback);
const RIDERS = env('RIDERS', 100);
const ORDERS = env('ORDERS', 200);
const CAPACITY = env('CAPACITY', 2);
const WINDOW_S = env('WINDOW_S', 60);    // orders arrive spread over this
const TIMEOUT_S = env('TIMEOUT_S', 600);
const SPEED = env('SPEED_MPS', 150);     // fast-forwarded so a run takes minutes
const TICK_MS = env('TICK_MS', 1500);    // ping + offer poll interval per rider
const IGNORE = env('IGNORE_RATE', 0.05); // offers left to expire

const center = { lat: env('LAT', 9 + Math.random() * 10), lng: env('LNG', 74 + Math.random() * 8) };
const jitter = (p, km) => ({
  lat: p.lat + ((Math.random() - 0.5) * km) / 55,
  lng: p.lng + ((Math.random() - 0.5) * km) / 55,
});
const metres = (a, b) => Math.hypot(a.lat - b.lat, (a.lng - b.lng) * Math.cos(a.lat * Math.PI / 180)) * 111_000;

const orders = new Map();
const violations = [];
const errors = [];
const waits = [];
let stop = false;

async function advance(rider, jobs, job) {
  if (!job.picked) {
    job.picked = ok(await setStatus(rider, job.order.id, 'PICKED_UP'));
    return;
  }
  // Free the slot before asking, so a fast new offer is not a false alarm.
  jobs.splice(jobs.indexOf(job), 1);
  if (ok(await setStatus(rider, job.order.id, 'DELIVERED'))) job.order.delivered = true;
  else jobs.push(job);
}

async function ride(rider) {
  let pos = jitter(center, 3);
  let wander = jitter(center, 3);
  let last = Date.now();
  const jobs = [];
  const seen = new Set();
  while (!stop) {
    const job = jobs.find((j) => !j.picked) ?? jobs[0];
    const target = job ? (job.picked ? job.order.drop : job.order.pickup) : wander;
    const step = (SPEED * (Date.now() - last)) / 1000;
    last = Date.now();
    const dist = metres(pos, target);
    const arrived = dist <= step;
    pos = arrived ? { ...target } : {
      lat: pos.lat + ((target.lat - pos.lat) * step) / dist,
      lng: pos.lng + ((target.lng - pos.lng) * step) / dist,
    };
    await ping(rider, pos);
    if (arrived) {
      if (job) await advance(rider, jobs, job);
      else wander = jitter(center, 3);
    }

    for (const offer of await getOffers(rider)) {
      const order = orders.get(offer.order_id);
      if (!order || seen.has(offer.offer_id)) continue; // not from this run, or handled
      seen.add(offer.offer_id);
      if (Math.random() < IGNORE) continue;
      if (!ok(await respond(rider, offer.offer_id))) continue;
      if (!order.winners.size) waits.push(Date.now() - order.acceptedAt);
      order.winners.add(rider.id);
      jobs.push({ order, picked: false });
      if (order.winners.size > 1) violations.push(`order ${order.id} won by ${order.winners.size} riders`);
      if (jobs.length > CAPACITY) violations.push(`rider ${rider.id} holds ${jobs.length} orders`);
    }
    await sleep(TICK_MS * (0.8 + Math.random() * 0.4));
  }
}

async function place(i, actors) {
  await sleep((i * WINDOW_S * 1000) / ORDERS);
  const customer = actors.customers[i % actors.customers.length];
  const restaurant = actors.restaurants[i % actors.restaurants.length];
  const key = randomUUID();

  // Every 10th order is submitted twice at once with the same idempotency key.
  const tries = await Promise.all(Array.from({ length: i % 10 === 0 ? 2 : 1 },
    () => createOrder(customer, restaurant, key)));
  const made = tries.filter(ok).map((r) => orderInfo(r.body));
  if (!made.length) must(tries[0], 'create order');
  if (new Set(made.map((o) => o.id)).size > 1) violations.push(`idempotency key ${key} made 2 orders`);

  const { id, total } = made[0];
  const pickup = {
    lat: restaurant.lat ?? restaurant.location?.lat ?? center.lat,
    lng: restaurant.lng ?? restaurant.location?.lng ?? center.lng,
  };
  const order = { id, customer, pickup, drop: jitter(pickup, 2), winners: new Set() };
  orders.set(id, order);

  const event = paymentEvent(id, total);
  must(await sendPayment(event), 'payment webhook');
  if (i % 7 === 0) await sendPayment(event); // replayed webhook

  order.acceptedAt = Date.now();
  must(await setStatus(restaurant, id, 'ACCEPTED'), 'ACCEPTED');
  await sleep(1000 + Math.random() * 3000); // cooking
  order.acceptedAt = Date.now(); // measure from READY
  must(await setStatus(restaurant, id, 'READY'), 'READY');
  order.ready = true;
}

const actors = await createActors({
  riders: RIDERS,
  restaurants: 20,
  customers: Math.min(ORDERS, 200),
  near: center,
  capacity: CAPACITY,
});

const started = Date.now();
const riding = actors.riders.map((r) => ride(r).catch((e) => errors.push(e.message)));
const all = () => [...orders.values()];
const progress = setInterval(() => console.log(
  `${Math.round((Date.now() - started) / 1000)}s: created ${orders.size}, ` +
  `delivered ${all().filter((o) => o.delivered).length}`), 5000);

await sleep(2000); // let riders report a first position
await Promise.all(Array.from({ length: ORDERS }, (_, i) =>
  place(i, actors).catch((e) => errors.push(e.message))));
while (all().some((o) => o.ready && !o.delivered) && Date.now() - started < TIMEOUT_S * 1000) {
  await sleep(1000);
}
stop = true;
clearInterval(progress);
await Promise.all(riding);

// Trust the server, not our own bookkeeping, for the final state.
let delivered = 0;
for (let i = 0; i < all().length; i += 20) {
  const batch = await Promise.all(all().slice(i, i + 20).map((o) => getOrder(o.customer, o.id)));
  delivered += batch.filter((r) => ok(r) && orderInfo(r.body).status === 'DELIVERED').length;
}

waits.sort((a, b) => a - b);
const pct = (p) => (waits.length ? (waits[Math.floor((waits.length - 1) * p)] / 1000).toFixed(1) : '-');
const serious = [...failures].filter(([k]) => / -> (0|5\d\d)$/.test(k));

console.log('\n=== Result ===');
console.log(`delivered (server view): ${delivered}/${ORDERS}`);
console.log(`READY -> accepted: p50 ${pct(0.5)}s, p95 ${pct(0.95)}s`);
console.log(`run time: ${Math.round((Date.now() - started) / 1000)}s`);
console.log(`invariant violations: ${violations.length}`);
violations.slice(0, 10).forEach((v) => console.log(`  ${v}`));
if (errors.length) console.log(`order errors: ${errors.length}, first: ${errors[0]}`);
if (failures.size) console.log('non-2xx responses (some 409s on accept are normal):');
for (const [k, n] of failures) console.log(`  ${n} x ${k}`);

const pass = delivered === ORDERS && !violations.length && !serious.length;
console.log(pass ? 'PASS' : 'FAIL');
process.exitCode = pass ? 0 : 1;
