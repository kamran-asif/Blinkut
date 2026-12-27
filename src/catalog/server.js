'use strict';

const http = require('http');
const config = require('../shared/config');
const { createLogger } = require('../shared/logger');
const { MetricsRegistry } = require('../shared/metrics');
const { DEFAULT_STORES, rankStoresByDistance } = require('../shared/geo');
const { BrokerClient } = require('../broker/client');
const { makeCorrelationId, sendJson, sendText, httpRequest, matchRoute } = require('../shared/http');

const log = createLogger('catalog');
const metrics = new MetricsRegistry('catalog');
const broker = new BrokerClient();

const CONSUMER_GROUP = 'catalog-projector';
const CONSUMER_ID = `catalog_${process.pid}`;

// CQRS read model
const readModel = {
  // store_id -> Map<product_id, productView>
  byStore: new Map(),
  // TTL cache: store_id -> { ts, payload }
  cache: new Map(),
  // idempotency for event projection
  processedEvents: new Set(),
  // Bonus: sales velocity history (array of { ts, store_id, product_id, qty })
  salesHistory: [],
  // Dark store directory synced from inventory
  stores: DEFAULT_STORES.map((s) => ({ ...s })),
};

function upsertProduct(storeId, productId, patch) {
  if (!readModel.byStore.has(storeId)) readModel.byStore.set(storeId, new Map());
  const storeMap = readModel.byStore.get(storeId);
  const existing = storeMap.get(productId) || {
    store_id: storeId,
    product_id: productId,
    name: `Flash Product ${productId}`,
    price_cents: 49900,
    available: 0,
    reserved: 0,
    sold: 0,
  };
  const updated = { ...existing, ...patch, updated_at: new Date().toISOString() };
  storeMap.set(productId, updated);
  // Invalidate cache for this store
  readModel.cache.delete(storeId);
  return updated;
}

function applyEvent(event) {
  if (!event || !event.event_id) return;
  if (readModel.processedEvents.has(event.event_id)) return;
  const p = event.payload || {};

  if (event.type === 'StockSeeded' || event.type === 'StockReserved' || event.type === 'StockReleased' || event.type === 'StockConfirmed') {
    if (p.store_id && p.product_id) {
      upsertProduct(p.store_id, p.product_id, {
        ...(p.name ? { name: p.name } : {}),
        ...(p.price_cents !== undefined ? { price_cents: p.price_cents } : {}),
        available: p.available ?? 0,
        reserved: p.reserved ?? 0,
        sold: p.sold ?? 0,
      });
    }
    if (event.type === 'StockConfirmed' && p.qty) {
      readModel.salesHistory.push({
        ts: Date.parse(event.timestamp || event.published_at || new Date().toISOString()) || Date.now(),
        store_id: p.store_id,
        product_id: p.product_id,
        qty: Number(p.qty),
        event_id: event.event_id,
      });
      if (readModel.salesHistory.length > 50000) {
        readModel.salesHistory.splice(0, readModel.salesHistory.length - 50000);
      }
    }
  }

  readModel.processedEvents.add(event.event_id);
  metrics.inc('catalog_events_projected_total', { type: event.type || 'unknown' });
}

let polling = false;
async function pollEvents() {
  if (polling) return;
  polling = true;
  try {
    const res = await broker.consume({
      topic: 'blinkut.events',
      group: CONSUMER_GROUP,
      consumerId: CONSUMER_ID,
      limit: 25,
    });
    if (res.status === 200 && Array.isArray(res.data?.messages)) {
      for (const msg of res.data.messages) {
        applyEvent(msg);
        await broker.ack({ topic: 'blinkut.events', group: CONSUMER_GROUP, eventId: msg.event_id });
      }
    }
  } catch {
    // Broker temporarily unavailable; keep serving cached read model
  } finally {
    polling = false;
  }
}

async function syncStores() {
  try {
    const res = await httpRequest(`${config.urls.inventory}/internal/stores`, { timeoutMs: 1500 });
    if (res.status === 200 && Array.isArray(res.data?.stores)) {
      readModel.stores = res.data.stores;
    }
  } catch {
    // Stay resilient when inventory is slow/down
  }
}

async function replayFromBroker() {
  readModel.byStore.clear();
  readModel.cache.clear();
  readModel.processedEvents.clear();
  readModel.salesHistory = [];
  const res = await broker.getTopicEvents('blinkut.events', 0);
  if (res.status !== 200) throw new Error('Failed to fetch topic events for replay');
  for (const evt of res.data.events || []) {
    applyEvent(evt);
  }
  return { replayed_events: (res.data.events || []).length, stores: readModel.byStore.size };
}

function getStoreProducts(storeId) {
  const cached = readModel.cache.get(storeId);
  if (cached && Date.now() - cached.ts < config.catalogCacheTtlMs) {
    metrics.inc('catalog_cache_hits_total');
    return { ...cached.payload, cache: 'HIT' };
  }
  metrics.inc('catalog_cache_misses_total');
  const storeMap = readModel.byStore.get(storeId);
  const products = storeMap ? Array.from(storeMap.values()) : [];
  const payload = { store_id: storeId, count: products.length, products };
  readModel.cache.set(storeId, { ts: Date.now(), payload });
  return { ...payload, cache: 'MISS' };
}

function findNearestStoresWithStock({ productId, lat, lng, qty = 1 }) {
  const originLat = Number(lat);
  const originLng = Number(lng);
  const minQty = Number(qty || 1);

  const candidates = [];
  for (const [storeId, storeMap] of readModel.byStore.entries()) {
    const prod = storeMap.get(productId);
    if (!prod || prod.available < minQty) continue;
    const meta = readModel.stores.find((s) => s.id === storeId) || {
      id: storeId,
      name: storeId,
      lat: 12.9716,
      lng: 77.5946,
      city: 'Bengaluru',
    };
    candidates.push({
      store_id: storeId,
      store_name: meta.name,
      city: meta.city,
      lat: meta.lat,
      lng: meta.lng,
      available: prod.available,
      price_cents: prod.price_cents,
    });
  }

  if (Number.isFinite(originLat) && Number.isFinite(originLng)) {
    return rankStoresByDistance(candidates, originLat, originLng);
  }
  return candidates.sort((a, b) => b.available - a.available);
}

/**
 * Bonus: Compute restock suggestions from rolling sales velocity.
 */
function computeRestockSuggestions({ storeId, windowMinutes, leadTimeMinutes, targetCoverageMinutes }) {
  const winMin = Math.max(Number(windowMinutes || config.restock.windowMinutes), 1);
  const leadMin = Math.max(Number(leadTimeMinutes || config.restock.leadTimeMinutes), 1);
  const targetMin = Math.max(Number(targetCoverageMinutes || config.restock.targetCoverageMinutes), leadMin);
  const safetyFactor = config.restock.safetyBufferFactor;
  const cutoff = Date.now() - winMin * 60 * 1000;

  // Aggregate confirmed sales in the rolling window
  const soldByKey = new Map();
  for (const sale of readModel.salesHistory) {
    if (sale.ts < cutoff) continue;
    if (storeId && sale.store_id !== storeId) continue;
    const k = `${sale.store_id}::${sale.product_id}`;
    soldByKey.set(k, (soldByKey.get(k) || 0) + sale.qty);
  }

  const suggestions = [];
  for (const [sId, storeMap] of readModel.byStore.entries()) {
    if (storeId && sId !== storeId) continue;
    for (const prod of storeMap.values()) {
      const k = `${sId}::${prod.product_id}`;
      const unitsSoldInWindow = soldByKey.get(k) || 0;
      const velocityPerMin = unitsSoldInWindow / winMin;
      const velocityPerHour = Number((velocityPerMin * 60).toFixed(2));
      const stockoutMinutes = velocityPerMin > 0 ? Number((prod.available / velocityPerMin).toFixed(1)) : null;
      const reorderPoint = Math.ceil(velocityPerMin * leadMin * safetyFactor);
      const targetStock = Math.ceil(velocityPerMin * targetMin * safetyFactor);
      const needsRestock = prod.available <= reorderPoint && velocityPerMin > 0;
      const suggestedRestockQty = needsRestock ? Math.max(0, targetStock - prod.available) : 0;

      let urgency = 'HEALTHY';
      if (prod.available === 0 && velocityPerMin > 0) urgency = 'CRITICAL';
      else if (stockoutMinutes !== null && stockoutMinutes <= leadMin) urgency = 'CRITICAL';
      else if (stockoutMinutes !== null && stockoutMinutes <= leadMin * 2) urgency = 'HIGH';
      else if (needsRestock) urgency = 'MEDIUM';
      else if (prod.available <= 5 && prod.sold > 0) urgency = 'LOW';

      suggestions.push({
        store_id: sId,
        product_id: prod.product_id,
        product_name: prod.name,
        available: prod.available,
        reserved: prod.reserved,
        sold_total: prod.sold,
        units_sold_in_window: unitsSoldInWindow,
        window_minutes: winMin,
        velocity_per_min: Number(velocityPerMin.toFixed(4)),
        velocity_per_hour: velocityPerHour,
        estimated_stockout_minutes: stockoutMinutes,
        reorder_point: reorderPoint,
        suggested_restock_qty: suggestedRestockQty,
        urgency,
        needs_restock: needsRestock,
      });
    }
  }

  const urgencyRank = { CRITICAL: 0, HIGH: 1, MEDIUM: 2, LOW: 3, HEALTHY: 4 };
  suggestions.sort(
    (a, b) =>
      urgencyRank[a.urgency] - urgencyRank[b.urgency] ||
      b.velocity_per_min - a.velocity_per_min ||
      a.available - b.available
  );

  return {
    generated_at: new Date().toISOString(),
    parameters: {
      window_minutes: winMin,
      lead_time_minutes: leadMin,
      target_coverage_minutes: targetMin,
      safety_buffer_factor: safetyFactor,
    },
    count: suggestions.length,
    suggestions,
  };
}

function createCatalogServer() {
  const pollTimer = setInterval(pollEvents, 120);
  const storeTimer = setInterval(syncStores, 5000);
  pollTimer.unref();
  storeTimer.unref();
  syncStores();

  const server = http.createServer(async (req, res) => {
    const started = Date.now();
    const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
    const pathname = url.pathname;
    const correlationId = makeCorrelationId(req.headers['x-correlation-id']);

    try {
      if (req.method === 'GET' && pathname === '/health') {
        return sendJson(res, 200, { status: 'ok', service: 'catalog' });
      }
      if (req.method === 'GET' && pathname === '/metrics') {
        return sendText(res, 200, metrics.toPrometheus());
      }

      // Bonus: GET /api/stores/nearest?product_id=...&lat=...&lng=...&qty=1
      if (req.method === 'GET' && pathname === '/api/stores/nearest') {
        const productId = url.searchParams.get('product_id');
        if (!productId) return sendJson(res, 400, { error: 'product_id query param required' });
        const matches = findNearestStoresWithStock({
          productId,
          lat: url.searchParams.get('lat'),
          lng: url.searchParams.get('lng'),
          qty: url.searchParams.get('qty') || 1,
        });
        return sendJson(res, 200, {
          product_id: productId,
          count: matches.length,
          nearest: matches[0] || null,
          stores: matches,
        });
      }

      // GET /api/stores/:storeId/products
      const storeMatch = matchRoute(pathname, '/api/stores/:storeId/products');
      if (storeMatch && req.method === 'GET') {
        return sendJson(res, 200, getStoreProducts(storeMatch.storeId));
      }

      // Bonus: GET /api/analytics/restock-suggestions
      if (req.method === 'GET' && pathname === '/api/analytics/restock-suggestions') {
        const result = computeRestockSuggestions({
          storeId: url.searchParams.get('store_id') || undefined,
          windowMinutes: url.searchParams.get('window_minutes') || undefined,
          leadTimeMinutes: url.searchParams.get('lead_time_minutes') || undefined,
          targetCoverageMinutes: url.searchParams.get('target_coverage_minutes') || undefined,
        });
        return sendJson(res, 200, result);
      }

      // M4: replay read model from event log
      if (req.method === 'POST' && pathname === '/internal/replay-read-model') {
        const result = await replayFromBroker();
        return sendJson(res, 200, { ok: true, ...result });
      }

      if (req.method === 'POST' && pathname === '/internal/admin/reset') {
        readModel.byStore.clear();
        readModel.cache.clear();
        readModel.processedEvents.clear();
        readModel.salesHistory = [];
        return sendJson(res, 200, { reset: true });
      }

      return sendJson(res, 404, { error: 'not_found', path: pathname });
    } catch (err) {
      log.error('Catalog error', { path: pathname, error: err.message, correlation_id: correlationId });
      return sendJson(res, err.statusCode || 500, { error: err.message });
    } finally {
      metrics.observe('http_request_duration_ms', { method: req.method }, Date.now() - started);
    }
  });

  server.on('close', () => {
    clearInterval(pollTimer);
    clearInterval(storeTimer);
  });
  return server;
}

if (require.main === module) {
  const server = createCatalogServer();
  server.listen(config.ports.catalog, () => {
    log.info('Catalog service listening', { port: config.ports.catalog });
  });
}

module.exports = { createCatalogServer };
