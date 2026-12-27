'use strict';

const fs = require('fs');
const path = require('path');
const http = require('http');
const crypto = require('crypto');
const config = require('../shared/config');
const { createLogger } = require('../shared/logger');
const { MetricsRegistry } = require('../shared/metrics');
const { DEFAULT_STORES, rankStoresByDistance } = require('../shared/geo');
const { BrokerClient } = require('../broker/client');
const { makeCorrelationId, readJsonBody, sendJson, sendText } = require('../shared/http');

const log = createLogger('inventory');
const metrics = new MetricsRegistry('inventory');
const broker = new BrokerClient();

const STATE_FILE = path.join(config.dataDir, 'inventory-state.json');

const state = {
  // `${store_id}::${product_id}` -> { store_id, product_id, available, reserved, sold, name, price_cents }
  stock: {},
  // reservation_id -> { reservation_id, store_id, product_id, qty, user_id, status, expires_at, created_at, fulfilled_from_fallback, requested_store_id, distance_km }
  reservations: {},
  // Transactional outbox (no dual writes)
  outbox: [],
  // Dark stores directory
  stores: DEFAULT_STORES.map((s) => ({ ...s })),
};

function stockKey(storeId, productId) {
  return `${storeId}::${productId}`;
}

function persistState() {
  fs.mkdirSync(config.dataDir, { recursive: true });
  const tmp = `${STATE_FILE}.tmp`;
  fs.writeFileSync(tmp, JSON.stringify(state));
  fs.renameSync(tmp, STATE_FILE);
}

function loadState() {
  if (!fs.existsSync(STATE_FILE)) return;
  try {
    const raw = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
    state.stock = raw.stock || {};
    state.reservations = raw.reservations || {};
    state.outbox = raw.outbox || [];
    if (Array.isArray(raw.stores) && raw.stores.length) state.stores = raw.stores;
    log.info('Loaded inventory state', { skus: Object.keys(state.stock).length, outbox: state.outbox.length });
  } catch (err) {
    log.error('Failed to load inventory state', { error: err.message });
  }
}

function enqueueOutbox(type, key, payload, correlationId) {
  const evt = {
    event_id: `evt_${crypto.randomBytes(8).toString('hex')}`,
    type,
    key,
    source: 'inventory',
    correlation_id: correlationId || `cor_${crypto.randomBytes(4).toString('hex')}`,
    timestamp: new Date().toISOString(),
    payload,
  };
  state.outbox.push({ event: evt, published: false, created_at: Date.now() });
  return evt;
}

let flushingOutbox = false;
async function flushOutbox() {
  if (flushingOutbox) return;
  const pending = state.outbox.filter((o) => !o.published);
  if (!pending.length) return;
  flushingOutbox = true;
  try {
    const batch = pending.slice(0, 50);
    const res = await broker.publish(
      'blinkut.events',
      batch.map((b) => b.event)
    );
    if (res.status >= 200 && res.status < 300) {
      for (const b of batch) b.published = true;
      // Keep published entries pruned to avoid unbounded memory growth
      if (state.outbox.length > 500) {
        state.outbox = state.outbox.filter((o) => !o.published);
      }
      persistState();
      metrics.inc('inventory_outbox_published_total', {}, batch.length);
    }
  } catch (err) {
    log.warn('Outbox flush retry scheduled', { error: err.message, pending: pending.length });
  } finally {
    flushingOutbox = false;
  }
}

function expireReservations() {
  const now = Date.now();
  let changed = false;
  for (const r of Object.values(state.reservations)) {
    if (r.status === 'ACTIVE' && r.expires_at <= now) {
      const rec = state.stock[stockKey(r.store_id, r.product_id)];
      if (rec) {
        rec.reserved = Math.max(0, rec.reserved - r.qty);
        rec.available += r.qty;
        enqueueOutbox(
          'StockReleased',
          `${r.store_id}:${r.product_id}`,
          {
            store_id: r.store_id,
            product_id: r.product_id,
            reservation_id: r.reservation_id,
            qty: r.qty,
            reason: 'ttl_expired',
            available: rec.available,
            reserved: rec.reserved,
            sold: rec.sold,
          },
          r.correlation_id
        );
      }
      r.status = 'EXPIRED';
      r.released_at = new Date().toISOString();
      metrics.inc('inventory_reservations_expired_total');
      changed = true;
    }
  }
  if (changed) {
    persistState();
    flushOutbox();
  }
}

function getStoreCoords(storeId) {
  return state.stores.find((s) => s.id === storeId) || null;
}

function findNearestInStockStore(requestedStoreId, productId, qty, lat, lng) {
  const originStore = getStoreCoords(requestedStoreId);
  const originLat = Number.isFinite(Number(lat)) ? Number(lat) : originStore ? originStore.lat : null;
  const originLng = Number.isFinite(Number(lng)) ? Number(lng) : originStore ? originStore.lng : null;

  // Build candidate stores that have stock for this product
  const candidates = [];
  for (const rec of Object.values(state.stock)) {
    if (rec.product_id !== productId) continue;
    if (rec.available < qty) continue;
    const meta = getStoreCoords(rec.store_id) || { id: rec.store_id, name: rec.store_id, lat: 12.9716, lng: 77.5946 };
    candidates.push({ ...meta, available: rec.available, reserved: rec.reserved, sold: rec.sold });
  }

  if (!candidates.length) return null;
  if (originLat === null || originLng === null) {
    candidates.sort((a, b) => b.available - a.available);
    return { ...candidates[0], distanceKm: null };
  }
  return rankStoresByDistance(candidates, originLat, originLng)[0];
}

function createInventoryServer() {
  loadState();
  const outboxTimer = setInterval(flushOutbox, 100);
  const ttlTimer = setInterval(expireReservations, 1000);
  outboxTimer.unref();
  ttlTimer.unref();

  const server = http.createServer(async (req, res) => {
    const started = Date.now();
    const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
    const pathname = url.pathname;
    const correlationId = makeCorrelationId(req.headers['x-correlation-id']);

    try {
      if (req.method === 'GET' && pathname === '/health') {
        return sendJson(res, 200, { status: 'ok', service: 'inventory' });
      }
      if (req.method === 'GET' && pathname === '/metrics') {
        return sendText(res, 200, metrics.toPrometheus());
      }
      if (req.method === 'GET' && pathname === '/internal/stores') {
        return sendJson(res, 200, { stores: state.stores });
      }
      if (req.method === 'GET' && pathname === '/internal/inventory') {
        const storeId = url.searchParams.get('store_id');
        const productId = url.searchParams.get('product_id');
        let items = Object.values(state.stock);
        if (storeId) items = items.filter((s) => s.store_id === storeId);
        if (productId) items = items.filter((s) => s.product_id === productId);
        return sendJson(res, 200, { count: items.length, items });
      }
      if (req.method === 'POST' && pathname === '/internal/stores') {
        const { body } = await readJsonBody(req);
        if (!body.id || !Number.isFinite(Number(body.lat)) || !Number.isFinite(Number(body.lng))) {
          return sendJson(res, 400, { error: 'id, lat, lng required' });
        }
        const existing = state.stores.findIndex((s) => s.id === body.id);
        const entry = {
          id: body.id,
          name: body.name || body.id,
          lat: Number(body.lat),
          lng: Number(body.lng),
          city: body.city || 'Bengaluru',
        };
        if (existing >= 0) state.stores[existing] = entry;
        else state.stores.push(entry);
        persistState();
        return sendJson(res, 201, entry);
      }
      if (req.method === 'POST' && pathname === '/internal/seed') {
        const { body } = await readJsonBody(req);
        const storeId = body.store_id;
        const productId = body.product_id;
        const stock = Number(body.stock);
        if (!storeId || !productId || !Number.isFinite(stock) || stock < 0) {
          return sendJson(res, 400, { error: 'store_id, product_id, and non-negative stock required' });
        }
        const key = stockKey(storeId, productId);
        state.stock[key] = {
          store_id: storeId,
          product_id: productId,
          name: body.name || `Flash Product ${productId}`,
          price_cents: Number(body.price_cents || 49900),
          available: stock,
          reserved: 0,
          sold: 0,
          updated_at: new Date().toISOString(),
        };
        // Register store in directory if coordinates were passed
        if (Number.isFinite(Number(body.lat)) && Number.isFinite(Number(body.lng))) {
          const idx = state.stores.findIndex((s) => s.id === storeId);
          const meta = { id: storeId, name: body.store_name || storeId, lat: Number(body.lat), lng: Number(body.lng), city: body.city || 'Bengaluru' };
          if (idx >= 0) state.stores[idx] = meta;
          else state.stores.push(meta);
        }
        enqueueOutbox(
          'StockSeeded',
          `${storeId}:${productId}`,
          {
            store_id: storeId,
            product_id: productId,
            name: state.stock[key].name,
            price_cents: state.stock[key].price_cents,
            available: stock,
            reserved: 0,
            sold: 0,
          },
          correlationId
        );
        persistState();
        await flushOutbox();
        return sendJson(res, 200, { ok: true, item: state.stock[key] });
      }

      if (req.method === 'POST' && pathname === '/internal/reserve') {
        const { body } = await readJsonBody(req);
        const requestedStoreId = body.store_id;
        const productId = body.product_id;
        const qty = Number(body.qty || 1);
        const userId = body.user_id || 'anonymous';
        const autoFallback = Boolean(body.auto_fallback_nearest);
        const ttlMs = Number(body.ttl_ms || config.reservationTtlMs);

        if (!requestedStoreId || !productId || !Number.isInteger(qty) || qty <= 0) {
          return sendJson(res, 400, { error: 'store_id, product_id, and positive integer qty required' });
        }

        let targetStoreId = requestedStoreId;
        let rec = state.stock[stockKey(targetStoreId, productId)];
        let fulfilledFromFallback = false;
        let distanceKm = null;

        // If requested store has insufficient stock and auto-fallback is enabled, pick nearest in-stock store!
        if ((!rec || rec.available < qty) && autoFallback) {
          const nearest = findNearestInStockStore(requestedStoreId, productId, qty, body.lat, body.lng);
          if (nearest) {
            targetStoreId = nearest.id;
            rec = state.stock[stockKey(targetStoreId, productId)];
            fulfilledFromFallback = targetStoreId !== requestedStoreId;
            distanceKm = nearest.distanceKm;
            metrics.inc('inventory_nearest_store_fallback_total', { product_id: productId });
          }
        }

        if (!rec || rec.available < qty) {
          metrics.inc('inventory_reserve_sold_out_total', { store_id: requestedStoreId, product_id: productId });
          return sendJson(res, 409, {
            error: 'SOLD_OUT',
            message: `Insufficient stock for ${productId} at ${requestedStoreId}`,
            store_id: requestedStoreId,
            product_id: productId,
            available: rec ? rec.available : 0,
          });
        }

        // Atomic decrement-and-reserve (single JS event-loop turn, zero race window)
        rec.available -= qty;
        rec.reserved += qty;
        rec.updated_at = new Date().toISOString();

        const reservationId = `res_${crypto.randomBytes(8).toString('hex')}`;
        const reservation = {
          reservation_id: reservationId,
          store_id: targetStoreId,
          requested_store_id: requestedStoreId,
          fulfilled_from_fallback: fulfilledFromFallback,
          distance_km: distanceKm,
          product_id: productId,
          qty,
          unit_price_cents: rec.price_cents || 49900,
          user_id: userId,
          status: 'ACTIVE',
          created_at: new Date().toISOString(),
          expires_at: Date.now() + ttlMs,
          correlation_id: correlationId,
        };
        state.reservations[reservationId] = reservation;

        enqueueOutbox(
          'StockReserved',
          `${targetStoreId}:${productId}`,
          {
            store_id: targetStoreId,
            requested_store_id: requestedStoreId,
            fulfilled_from_fallback: fulfilledFromFallback,
            distance_km: distanceKm,
            product_id: productId,
            reservation_id: reservationId,
            qty,
            user_id: userId,
            available: rec.available,
            reserved: rec.reserved,
            sold: rec.sold,
          },
          correlationId
        );
        persistState();
        metrics.inc('inventory_reserve_success_total', { store_id: targetStoreId, product_id: productId });
        return sendJson(res, 201, reservation);
      }

      if (req.method === 'POST' && pathname === '/internal/confirm') {
        const { body } = await readJsonBody(req);
        const reservation = state.reservations[body.reservation_id];
        if (!reservation) return sendJson(res, 404, { error: 'reservation_not_found' });
        if (reservation.status === 'CONFIRMED') {
          return sendJson(res, 200, { ...reservation, idempotent: true });
        }
        if (reservation.status !== 'ACTIVE') {
          return sendJson(res, 409, { error: `reservation_${reservation.status.toLowerCase()}`, reservation });
        }
        const rec = state.stock[stockKey(reservation.store_id, reservation.product_id)];
        if (rec) {
          rec.reserved = Math.max(0, rec.reserved - reservation.qty);
          rec.sold += reservation.qty;
          rec.updated_at = new Date().toISOString();
        }
        reservation.status = 'CONFIRMED';
        reservation.confirmed_at = new Date().toISOString();
        enqueueOutbox(
          'StockConfirmed',
          `${reservation.store_id}:${reservation.product_id}`,
          {
            store_id: reservation.store_id,
            product_id: reservation.product_id,
            reservation_id: reservation.reservation_id,
            order_id: body.order_id || null,
            qty: reservation.qty,
            available: rec ? rec.available : 0,
            reserved: rec ? rec.reserved : 0,
            sold: rec ? rec.sold : 0,
          },
          correlationId
        );
        persistState();
        await flushOutbox();
        return sendJson(res, 200, reservation);
      }

      if (req.method === 'POST' && pathname === '/internal/release') {
        const { body } = await readJsonBody(req);
        const reservation = state.reservations[body.reservation_id];
        if (!reservation) return sendJson(res, 404, { error: 'reservation_not_found' });
        if (reservation.status === 'RELEASED' || reservation.status === 'EXPIRED') {
          return sendJson(res, 200, { ...reservation, idempotent: true });
        }
        if (reservation.status === 'CONFIRMED') {
          return sendJson(res, 409, { error: 'cannot_release_confirmed_reservation' });
        }
        const rec = state.stock[stockKey(reservation.store_id, reservation.product_id)];
        if (rec) {
          rec.reserved = Math.max(0, rec.reserved - reservation.qty);
          rec.available += reservation.qty;
          rec.updated_at = new Date().toISOString();
        }
        reservation.status = 'RELEASED';
        reservation.released_at = new Date().toISOString();
        enqueueOutbox(
          'StockReleased',
          `${reservation.store_id}:${reservation.product_id}`,
          {
            store_id: reservation.store_id,
            product_id: reservation.product_id,
            reservation_id: reservation.reservation_id,
            qty: reservation.qty,
            reason: body.reason || 'saga_compensation',
            available: rec ? rec.available : 0,
            reserved: rec ? rec.reserved : 0,
            sold: rec ? rec.sold : 0,
          },
          correlationId
        );
        persistState();
        await flushOutbox();
        return sendJson(res, 200, reservation);
      }

      if (req.method === 'GET' && pathname.startsWith('/internal/reservations/')) {
        const id = decodeURIComponent(pathname.split('/').pop());
        const r = state.reservations[id];
        if (!r) return sendJson(res, 404, { error: 'reservation_not_found' });
        return sendJson(res, 200, r);
      }

      if (req.method === 'POST' && pathname === '/internal/admin/reset') {
        state.stock = {};
        state.reservations = {};
        state.outbox = [];
        state.stores = DEFAULT_STORES.map((s) => ({ ...s }));
        persistState();
        return sendJson(res, 200, { reset: true });
      }

      return sendJson(res, 404, { error: 'not_found', path: pathname });
    } catch (err) {
      log.error('Inventory error', { path: pathname, error: err.message, correlation_id: correlationId });
      return sendJson(res, err.statusCode || 500, { error: err.message });
    } finally {
      metrics.observe('http_request_duration_ms', { method: req.method }, Date.now() - started);
    }
  });

  server.on('close', () => {
    clearInterval(outboxTimer);
    clearInterval(ttlTimer);
  });
  return server;
}

if (require.main === module) {
  const server = createInventoryServer();
  server.listen(config.ports.inventory, () => {
    log.info('Inventory service listening', { port: config.ports.inventory });
  });
}

module.exports = { createInventoryServer };
