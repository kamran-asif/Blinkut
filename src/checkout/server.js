'use strict';

const fs = require('fs');
const path = require('path');
const http = require('http');
const crypto = require('crypto');
const config = require('../shared/config');
const { createLogger } = require('../shared/logger');
const { MetricsRegistry } = require('../shared/metrics');
const { signWebhook, verifyWebhookSignature } = require('../shared/auth');
const { BrokerClient } = require('../broker/client');
const { makeCorrelationId, readJsonBody, sendJson, sendText, httpRequest, matchRoute } = require('../shared/http');

const log = createLogger('checkout');
const metrics = new MetricsRegistry('checkout');
const broker = new BrokerClient();

const STATE_FILE = path.join(config.dataDir, 'checkout-state.json');

const state = {
  // order_id -> order object
  orders: {},
  // idempotencyKey -> order_id
  idempotency: {},
  // webhook dedup key -> true
  processedWebhooks: {},
  // reservation_id -> order_id
  byReservation: {},
};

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
    state.orders = raw.orders || {};
    state.idempotency = raw.idempotency || {};
    state.processedWebhooks = raw.processedWebhooks || {};
    state.byReservation = raw.byReservation || {};
  } catch (err) {
    log.error('Failed to load checkout state', { error: err.message });
  }
}

async function emitEvent(type, key, payload, correlationId) {
  try {
    await broker.publish(
      'blinkut.events',
      {
        event_id: `evt_${crypto.randomBytes(8).toString('hex')}`,
        type,
        key,
        source: 'checkout',
        correlation_id: correlationId,
        timestamp: new Date().toISOString(),
        payload,
      },
      correlationId
    );
  } catch (err) {
    log.warn('Failed to publish checkout event', { type, error: err.message, correlation_id: correlationId });
  }
}

function scheduleMockPaymentWebhook(order, correlationId) {
  if (process.env.DISABLE_AUTO_PAYMENT_WEBHOOK === 'true') return;
  const delayMs = config.mockPaymentDelayMs;
  const shouldFail = Math.random() < config.mockPaymentFailRate;
  const timer = setTimeout(async () => {
    const payload = JSON.stringify({
      order_id: order.id,
      payment_id: order.payment_id,
      status: shouldFail ? 'FAILED' : 'PAID',
      amount_cents: order.amount_cents,
    });
    const sig = signWebhook(payload, config.webhookSecret);
    try {
      await httpRequest(`${config.urls.checkout}/api/payments/webhook`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Signature': sig,
          'X-Correlation-Id': correlationId,
        },
        body: payload,
      });
    } catch (err) {
      log.warn('Mock payment webhook delivery failed', { order_id: order.id, error: err.message });
    }
  }, delayMs);
  timer.unref();
}

function createCheckoutServer() {
  loadState();

  const server = http.createServer(async (req, res) => {
    const started = Date.now();
    const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
    const pathname = url.pathname;
    const correlationId = makeCorrelationId(req.headers['x-correlation-id']);

    try {
      if (req.method === 'GET' && pathname === '/health') {
        return sendJson(res, 200, { status: 'ok', service: 'checkout' });
      }
      if (req.method === 'GET' && pathname === '/metrics') {
        return sendText(res, 200, metrics.toPrometheus());
      }

      // POST /api/checkout (with Idempotency-Key)
      if (req.method === 'POST' && pathname === '/api/checkout') {
        const { body } = await readJsonBody(req);
        const idemKey = req.headers['idempotency-key'] || body.idempotency_key;
        if (!idemKey) {
          return sendJson(res, 400, { error: 'Idempotency-Key header required' });
        }
        if (state.idempotency[idemKey]) {
          const existing = state.orders[state.idempotency[idemKey]];
          metrics.inc('checkout_idempotent_hits_total');
          return sendJson(res, 200, { ...existing, idempotent: true });
        }
        const reservationId = body.reservation_id;
        if (!reservationId) {
          return sendJson(res, 400, { error: 'reservation_id required' });
        }
        if (state.byReservation[reservationId]) {
          const existing = state.orders[state.byReservation[reservationId]];
          state.idempotency[idemKey] = existing.id;
          persistState();
          return sendJson(res, 200, { ...existing, idempotent: true });
        }

        // Fetch reservation details from inventory service
        const invRes = await httpRequest(`${config.urls.inventory}/internal/reservations/${encodeURIComponent(reservationId)}`, {
          headers: { 'X-Correlation-Id': correlationId },
        });
        if (invRes.status !== 200) {
          return sendJson(res, invRes.status, invRes.data || { error: 'reservation_lookup_failed' });
        }
        const reservation = invRes.data;
        if (reservation.status !== 'ACTIVE') {
          return sendJson(res, 409, { error: `reservation_${reservation.status.toLowerCase()}`, reservation });
        }

        const orderId = `ord_${crypto.randomBytes(8).toString('hex')}`;
        const paymentId = `pay_${crypto.randomBytes(8).toString('hex')}`;
        const order = {
          id: orderId,
          order_id: orderId,
          reservation_id: reservationId,
          payment_id: paymentId,
          store_id: reservation.store_id,
          requested_store_id: reservation.requested_store_id || reservation.store_id,
          fulfilled_from_fallback: Boolean(reservation.fulfilled_from_fallback),
          distance_km: reservation.distance_km ?? null,
          product_id: reservation.product_id,
          qty: reservation.qty,
          amount_cents: (reservation.unit_price_cents || 49900) * reservation.qty,
          user_id: req.headers['x-user-id'] || reservation.user_id || 'anonymous',
          status: 'PENDING_PAYMENT',
          correlation_id: correlationId,
          created_at: new Date().toISOString(),
          updated_at: new Date().toISOString(),
        };

        state.orders[orderId] = order;
        state.idempotency[idemKey] = orderId;
        state.byReservation[reservationId] = orderId;
        persistState();

        metrics.inc('checkout_orders_created_total', { store_id: order.store_id });
        await emitEvent('OrderCreated', `${order.store_id}:${order.product_id}`, order, correlationId);

        if (body.simulate_payment !== false) {
          scheduleMockPaymentWebhook(order, correlationId);
        }

        return sendJson(res, 201, order);
      }

      // POST /api/payments/webhook
      if (req.method === 'POST' && pathname === '/api/payments/webhook') {
        const { raw, body } = await readJsonBody(req);
        const sigHeader = req.headers['x-signature'];
        const check = verifyWebhookSignature(sigHeader, raw, config.webhookSecret);
        if (!check.valid) {
          metrics.inc('checkout_webhook_invalid_signature_total');
          log.warn('Rejected webhook with invalid signature', { reason: check.reason, correlation_id: correlationId });
          return sendJson(res, 401, { error: 'invalid_signature', reason: check.reason });
        }

        const orderId = body.order_id;
        const paymentStatus = String(body.status || 'PAID').toUpperCase();
        const order = state.orders[orderId];
        if (!order) {
          return sendJson(res, 404, { error: 'order_not_found', order_id: orderId });
        }

        const dedupKey = `${orderId}:${body.payment_id || order.payment_id}:${paymentStatus}`;
        if (state.processedWebhooks[dedupKey]) {
          metrics.inc('checkout_webhook_deduplicated_total');
          return sendJson(res, 200, { ok: true, idempotent: true, status: order.status });
        }

        if (paymentStatus === 'PAID' || paymentStatus === 'SUCCEEDED') {
          const confirmRes = await httpRequest(`${config.urls.inventory}/internal/confirm`, {
            method: 'POST',
            headers: { 'X-Correlation-Id': correlationId },
            body: { reservation_id: order.reservation_id, order_id: order.id },
          });
          if (confirmRes.status !== 200) {
            order.status = 'FAILED';
            order.failure_reason = `confirm_failed_${confirmRes.status}`;
            order.updated_at = new Date().toISOString();
            persistState();
            return sendJson(res, 409, { error: order.failure_reason, order });
          }
          order.status = 'CONFIRMED';
          order.paid_at = new Date().toISOString();
          order.updated_at = new Date().toISOString();
          state.processedWebhooks[dedupKey] = true;
          persistState();

          metrics.inc('checkout_orders_confirmed_total', { store_id: order.store_id });
          await emitEvent(
            'OrderConfirmed',
            `${order.store_id}:${order.product_id}`,
            {
              order_id: order.id,
              reservation_id: order.reservation_id,
              store_id: order.store_id,
              product_id: order.product_id,
              qty: order.qty,
              amount_cents: order.amount_cents,
              user_id: order.user_id,
              status: 'CONFIRMED',
              confirmed_at: order.paid_at,
            },
            correlationId
          );
          return sendJson(res, 200, { ok: true, id: order.id, status: order.status });
        }

        // Compensation path on payment failure
        await httpRequest(`${config.urls.inventory}/internal/release`, {
          method: 'POST',
          headers: { 'X-Correlation-Id': correlationId },
          body: { reservation_id: order.reservation_id, reason: 'payment_failed' },
        });
        order.status = 'CANCELLED';
        order.failure_reason = body.reason || 'payment_failed';
        order.updated_at = new Date().toISOString();
        state.processedWebhooks[dedupKey] = true;
        persistState();

        metrics.inc('checkout_orders_cancelled_total', { store_id: order.store_id });
        await emitEvent(
          'OrderCancelled',
          `${order.store_id}:${order.product_id}`,
          {
            order_id: order.id,
            reservation_id: order.reservation_id,
            store_id: order.store_id,
            product_id: order.product_id,
            qty: order.qty,
            reason: order.failure_reason,
            status: 'CANCELLED',
          },
          correlationId
        );
        return sendJson(res, 200, { ok: true, id: order.id, status: order.status });
      }

      // GET /api/orders/:id
      const orderMatch = matchRoute(pathname, '/api/orders/:id');
      if (orderMatch && req.method === 'GET') {
        const order = state.orders[orderMatch.id];
        if (!order) return sendJson(res, 404, { error: 'order_not_found' });
        return sendJson(res, 200, order);
      }

      if (req.method === 'POST' && pathname === '/internal/admin/reset') {
        state.orders = {};
        state.idempotency = {};
        state.processedWebhooks = {};
        state.byReservation = {};
        persistState();
        return sendJson(res, 200, { reset: true });
      }

      return sendJson(res, 404, { error: 'not_found', path: pathname });
    } catch (err) {
      log.error('Checkout error', { path: pathname, error: err.message, correlation_id: correlationId });
      return sendJson(res, err.statusCode || 500, { error: err.message });
    } finally {
      metrics.observe('http_request_duration_ms', { method: req.method }, Date.now() - started);
    }
  });

  return server;
}

if (require.main === module) {
  const server = createCheckoutServer();
  server.listen(config.ports.checkout, () => {
    log.info('Checkout service listening', { port: config.ports.checkout });
  });
}

module.exports = { createCheckoutServer };
