'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { execFile } = require('child_process');
const { promisify } = require('util');
const execFileAsync = promisify(execFile);

// Configure isolated test environment BEFORE importing services
const TMP_DIR = fs.mkdtempSync(path.join(os.tmpdir(), 'blinkut-test-'));
process.env.DATA_DIR = TMP_DIR;
process.env.LOG_SILENT = 'true';
process.env.ENABLE_EVAL_HOOKS = 'true';
process.env.DISABLE_AUTO_PAYMENT_WEBHOOK = 'true';
process.env.PAYMENT_WEBHOOK_SECRET = 'whsec_aiopen_r2_test';
process.env.BROKER_MAX_RETRIES = '2';
process.env.BROKER_VISIBILITY_TIMEOUT_MS = '1000';
process.env.BROKER_RECLAIM_INTERVAL_MS = '150';

process.env.GATEWAY_PORT = '3200';
process.env.CATALOG_PORT = '3201';
process.env.INVENTORY_PORT = '3202';
process.env.CHECKOUT_PORT = '3203';
process.env.BROKER_PORT = '3204';
process.env.NOTIFICATION_PORT = '3205';

process.env.GATEWAY_URL = 'http://127.0.0.1:3200';
process.env.CATALOG_URL = 'http://127.0.0.1:3201';
process.env.INVENTORY_URL = 'http://127.0.0.1:3202';
process.env.CHECKOUT_URL = 'http://127.0.0.1:3203';
process.env.BROKER_URL = 'http://127.0.0.1:3204';
process.env.NOTIFICATION_URL = 'http://127.0.0.1:3205';

const { createBrokerServer } = require('../src/broker/server');
const { createInventoryServer } = require('../src/inventory/server');
const { createCheckoutServer } = require('../src/checkout/server');
const { createCatalogServer } = require('../src/catalog/server');
const { createNotificationServer } = require('../src/notification/worker');
const { createGatewayServer } = require('../src/gateway/server');
const { signWebhook } = require('../src/shared/auth');
const { httpRequest } = require('../src/shared/http');

const GW = process.env.GATEWAY_URL;
const BROKER = process.env.BROKER_URL;
const CATALOG = process.env.CATALOG_URL;
const NOTIF = process.env.NOTIFICATION_URL;

let servers = [];

function listen(server, port) {
  return new Promise((resolve) => server.listen(port, () => resolve(server)));
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitFor(fn, timeoutMs = 4000, intervalMs = 100) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = await fn();
    if (val) return val;
    await sleep(intervalMs);
  }
  throw new Error('waitFor timed out');
}

test.before(async () => {
  servers = [
    await listen(createBrokerServer(), 3204),
    await listen(createInventoryServer(), 3202),
    await listen(createCatalogServer(), 3201),
    await listen(createCheckoutServer(), 3203),
    await listen(createNotificationServer(), 3205),
    await listen(createGatewayServer(), 3200),
  ];
});

test.after(async () => {
  for (const s of servers) {
    await new Promise((resolve) => s.close(resolve));
  }
  fs.rmSync(TMP_DIR, { recursive: true, force: true });
});

test('M2: Zero oversell under 50 concurrent reservation requests for 10 units', async () => {
  const setup = await httpRequest(`${GW}/api/eval/setup`, {
    method: 'POST',
    body: { store_id: 'store-1', product_id: 'prod-flash', stock: 10, users: 50 },
  });
  assert.equal(setup.status, 200);
  assert.equal(setup.data.users.length, 50);

  const results = await Promise.all(
    setup.data.users.map((u) =>
      httpRequest(`${GW}/api/cart/reserve`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${u.token}` },
        body: { store_id: 'store-1', product_id: 'prod-flash', qty: 1 },
      })
    )
  );

  const ok = results.filter((r) => r.status === 201);
  const soldOut = results.filter((r) => r.status === 409);
  assert.equal(ok.length, 10, 'Exactly 10 reservations must succeed');
  assert.equal(soldOut.length, 40, 'Remaining 40 requests must receive 409 SOLD_OUT');
});

test('M3: Checkout saga, idempotency, HMAC webhook verification, and compensation', async () => {
  await httpRequest(`${GW}/api/eval/setup`, {
    method: 'POST',
    body: { store_id: 'store-saga', product_id: 'prod-saga', stock: 2, users: 2 },
  });

  // 1. Reserve & checkout (PAID)
  const res1 = await httpRequest(`${GW}/api/cart/reserve`, {
    method: 'POST',
    body: { store_id: 'store-saga', product_id: 'prod-saga', qty: 1 },
  });
  assert.equal(res1.status, 201);

  const co1 = await httpRequest(`${GW}/api/checkout`, {
    method: 'POST',
    headers: { 'Idempotency-Key': 'idem-key-1' },
    body: { reservation_id: res1.data.reservation_id },
  });
  assert.equal(co1.status, 201);
  assert.equal(co1.data.status, 'PENDING_PAYMENT');

  // Idempotent retry returns same order
  const co1Dup = await httpRequest(`${GW}/api/checkout`, {
    method: 'POST',
    headers: { 'Idempotency-Key': 'idem-key-1' },
    body: { reservation_id: res1.data.reservation_id },
  });
  assert.equal(co1Dup.data.id, co1.data.id);
  assert.equal(co1Dup.data.idempotent, true);

  // Invalid webhook signature rejected
  const rawBody = JSON.stringify({ order_id: co1.data.id, payment_id: co1.data.payment_id, status: 'PAID' });
  const badWh = await httpRequest(`${GW}/api/payments/webhook`, {
    method: 'POST',
    headers: { 'X-Signature': 't=123456,v1=deadbeef' },
    body: rawBody,
  });
  assert.equal(badWh.status, 401);

  // Valid signed webhook confirms order
  const goodSig = signWebhook(rawBody, 'whsec_aiopen_r2_test');
  const goodWh = await httpRequest(`${GW}/api/payments/webhook`, {
    method: 'POST',
    headers: { 'X-Signature': goodSig },
    body: rawBody,
  });
  assert.equal(goodWh.status, 200);
  assert.equal(goodWh.data.status, 'CONFIRMED');

  const orderCheck = await httpRequest(`${GW}/api/orders/${co1.data.id}`);
  assert.equal(orderCheck.data.status, 'CONFIRMED');

  // 2. Compensation on FAILED payment releases stock back to available
  const res2 = await httpRequest(`${GW}/api/cart/reserve`, {
    method: 'POST',
    body: { store_id: 'store-saga', product_id: 'prod-saga', qty: 1 },
  });
  const co2 = await httpRequest(`${GW}/api/checkout`, {
    method: 'POST',
    headers: { 'Idempotency-Key': 'idem-key-2' },
    body: { reservation_id: res2.data.reservation_id },
  });
  const failBody = JSON.stringify({ order_id: co2.data.id, payment_id: co2.data.payment_id, status: 'FAILED' });
  const failWh = await httpRequest(`${GW}/api/payments/webhook`, {
    method: 'POST',
    headers: { 'X-Signature': signWebhook(failBody, 'whsec_aiopen_r2_test') },
    body: failBody,
  });
  assert.equal(failWh.status, 200);
  assert.equal(failWh.data.status, 'CANCELLED');

  // Released unit can be reserved again
  const res3 = await httpRequest(`${GW}/api/cart/reserve`, {
    method: 'POST',
    body: { store_id: 'store-saga', product_id: 'prod-saga', qty: 1 },
  });
  assert.equal(res3.status, 201);
});

test('G2: Poison message goes to DLQ after max retries and replays cleanly via CLI tool', async () => {
  const evtId = 'evt_poison_g2_test';
  await httpRequest(`${BROKER}/publish`, {
    method: 'POST',
    body: {
      topic: 'blinkut.events',
      event: {
        event_id: evtId,
        type: 'NotificationTest',
        key: 'store-dlq:prod-dlq',
        max_retries: 2,
        payload: {
          order_id: 'ord_poison_1',
          user_id: 'user_poison',
          poison: true,
          poison_reason: 'bad_schema_v1',
        },
      },
    },
  });

  // Wait until message lands in DLQ
  const dlqEntry = await waitFor(async () => {
    const res = await httpRequest(`${GW}/api/dlq?status=PENDING_REPLAY`);
    return res.data?.items?.find((d) => d.event_id === evtId) || null;
  });
  assert.equal(dlqEntry.attempts, 2);
  assert.equal(dlqEntry.error, 'bad_schema_v1');

  // Replay using the G2 CLI tool with patched payload
  const { stdout: out } = await execFileAsync(
    process.execPath,
    [
      path.join(__dirname, '..', 'tools', 'dlq-replay.js'),
      'replay',
      '--id',
      dlqEntry.dlq_id,
      '--patch',
      '{"poison":false}',
    ],
    { env: { ...process.env, BROKER_URL: BROKER }, encoding: 'utf8' }
  );
  const parsed = JSON.parse(out);
  assert.equal(parsed.replayed_count, 1);

  // Verify notification worker delivers it after replay
  const delivered = await waitFor(async () => {
    const res = await httpRequest(`${NOTIF}/notifications`);
    return res.data?.items?.find((n) => n.event_id === evtId) || null;
  });
  assert.equal(delivered.order_id, 'ord_poison_1');
});

test('Bonus 1: Fulfil from the nearest store that has stock', async () => {
  // Seed Indiranagar with 0 stock, Koramangala (nearer) with 5, Whitefield (farther) with 20
  await httpRequest(`${GW}/api/eval/setup`, {
    method: 'POST',
    body: { store_id: 'store-indiranagar', product_id: 'prod-geo', stock: 0, users: 0 },
  });
  await httpRequest(`${GW}/api/eval/setup`, {
    method: 'POST',
    body: { store_id: 'store-koramangala', product_id: 'prod-geo', stock: 5, users: 0 },
  });
  await httpRequest(`${GW}/api/eval/setup`, {
    method: 'POST',
    body: { store_id: 'store-whitefield', product_id: 'prod-geo', stock: 20, users: 0 },
  });

  // Query catalog nearest-store endpoint (wait for CQRS projection)
  const nearestRes = await waitFor(async () => {
    const res = await httpRequest(
      `${GW}/api/stores/nearest?product_id=prod-geo&lat=12.9784&lng=77.6408&qty=1`
    );
    return res.data?.stores?.length >= 2 ? res.data : null;
  });
  assert.equal(nearestRes.nearest.store_id, 'store-koramangala');
  assert.ok(nearestRes.stores[0].distanceKm < nearestRes.stores[1].distanceKm);

  // Reserve at out-of-stock Indiranagar with auto_fallback_nearest: true
  const fallbackReserve = await httpRequest(`${GW}/api/cart/reserve`, {
    method: 'POST',
    body: {
      store_id: 'store-indiranagar',
      product_id: 'prod-geo',
      qty: 1,
      auto_fallback_nearest: true,
    },
  });
  assert.equal(fallbackReserve.status, 201);
  assert.equal(fallbackReserve.data.requested_store_id, 'store-indiranagar');
  assert.equal(fallbackReserve.data.store_id, 'store-koramangala');
  assert.equal(fallbackReserve.data.fulfilled_from_fallback, true);
  assert.ok(fallbackReserve.data.distance_km > 0);
});

test('Bonus 2: Restock suggestions calculated from sales velocity', async () => {
  await httpRequest(`${GW}/api/eval/setup`, {
    method: 'POST',
    body: { store_id: 'store-vel', product_id: 'prod-vel', stock: 6, users: 0 },
  });

  // Sell 5 units and confirm payment webhook
  const r = await httpRequest(`${GW}/api/cart/reserve`, {
    method: 'POST',
    body: { store_id: 'store-vel', product_id: 'prod-vel', qty: 5 },
  });
  const co = await httpRequest(`${GW}/api/checkout`, {
    method: 'POST',
    headers: { 'Idempotency-Key': 'idem-vel-1' },
    body: { reservation_id: r.data.reservation_id },
  });
  const paidBody = JSON.stringify({ order_id: co.data.id, payment_id: co.data.payment_id, status: 'PAID' });
  await httpRequest(`${GW}/api/payments/webhook`, {
    method: 'POST',
    headers: { 'X-Signature': signWebhook(paidBody, 'whsec_aiopen_r2_test') },
    body: paidBody,
  });

  // Wait for CQRS projector to ingest StockConfirmed event
  const suggestion = await waitFor(async () => {
    const res = await httpRequest(
      `${GW}/api/analytics/restock-suggestions?store_id=store-vel&window_minutes=10&lead_time_minutes=30`
    );
    const item = res.data?.suggestions?.find((s) => s.product_id === 'prod-vel');
    return item && item.units_sold_in_window === 5 ? item : null;
  });

  assert.equal(suggestion.available, 1);
  assert.equal(suggestion.velocity_per_min, 0.5);
  assert.equal(suggestion.velocity_per_hour, 30);
  assert.equal(suggestion.estimated_stockout_minutes, 2);
  assert.equal(suggestion.urgency, 'CRITICAL');
  assert.equal(suggestion.needs_restock, true);
  assert.ok(suggestion.suggested_restock_qty > 0);
});

test('M4: CQRS read model rebuilds accurately via replay from events', async () => {
  const replay = await httpRequest(`${CATALOG}/internal/replay-read-model`, { method: 'POST' });
  assert.equal(replay.status, 200);
  assert.ok(replay.data.replayed_events > 0);

  const products = await httpRequest(`${GW}/api/stores/store-vel/products`);
  assert.equal(products.status, 200);
  const prod = products.data.products.find((p) => p.product_id === 'prod-vel');
  assert.equal(prod.available, 1);
  assert.equal(prod.sold, 5);
});
