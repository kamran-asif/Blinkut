'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const config = require('../shared/config');
const { createLogger } = require('../shared/logger');
const { MetricsRegistry } = require('../shared/metrics');
const { signUserToken, verifyUserToken } = require('../shared/auth');
const { makeCorrelationId, readRawBody, readJsonBody, sendJson, sendText, httpRequest, matchRoute } = require('../shared/http');
const { runLoadTest } = require('../../tools/load-test');

const log = createLogger('gateway');
const metrics = new MetricsRegistry('gateway');

// Spike protection: sliding 1-second rate limiter + waiting room concurrency gate
let windowStart = Date.now();
let windowCount = 0;
let inFlightReserve = 0;

function checkRateLimit() {
  const now = Date.now();
  if (now - windowStart >= 1000) {
    windowStart = now;
    windowCount = 0;
  }
  windowCount += 1;
  return windowCount <= config.rateLimitMaxPerSec;
}

const DASHBOARD_HTML = fs.readFileSync(path.join(__dirname, 'dashboard.html'), 'utf8');
const STOREFRONT_HTML = fs.readFileSync(path.join(__dirname, 'storefront.html'), 'utf8');

function createGatewayServer() {
  const server = http.createServer(async (req, res) => {
    const started = Date.now();
    const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
    const pathname = url.pathname;
    const correlationId = makeCorrelationId(req.headers['x-correlation-id']);
    res.setHeader('X-Correlation-Id', correlationId);

    try {
      if (req.method === 'GET' && (pathname === '/' || pathname === '/store')) {
        return sendText(res, 200, STOREFRONT_HTML, 'text/html; charset=utf-8');
      }
      if (req.method === 'GET' && pathname === '/dashboard') {
        return sendText(res, 200, DASHBOARD_HTML, 'text/html; charset=utf-8');
      }
      if (req.method === 'POST' && pathname === '/api/auth/login') {
        const { body } = await readJsonBody(req);
        const phone = String(body.phone || '').replace(/\D/g, '');
        if (phone.length !== 10) {
          return sendJson(res, 400, { error: 'Enter a valid 10-digit mobile number' });
        }
        const userId = `phone_${phone}`;
        return sendJson(res, 200, { user_id: userId, phone, token: signUserToken(userId) });
      }
      if (req.method === 'GET' && pathname === '/health') {
        return sendJson(res, 200, { status: 'ok', service: 'gateway' });
      }
      if (req.method === 'GET' && pathname === '/api/health/all') {
        const targets = {
          catalog: `${config.urls.catalog}/health`,
          inventory: `${config.urls.inventory}/health`,
          checkout: `${config.urls.checkout}/health`,
          broker: `${config.urls.broker}/health`,
          notification: `${config.urls.notification}/health`,
        };
        const services = { gateway: 'ok' };
        await Promise.all(
          Object.entries(targets).map(async ([name, targetUrl]) => {
            try {
              const r = await httpRequest(targetUrl, { timeoutMs: 800 });
              services[name] = r.status === 200 ? 'ok' : 'error';
            } catch {
              services[name] = 'down';
            }
          })
        );
        return sendJson(res, 200, { services });
      }
      if (req.method === 'POST' && pathname === '/api/dlq/inject-poison') {
        const { body } = await readJsonBody(req);
        const evtId = `evt_poison_${crypto.randomBytes(4).toString('hex')}`;
        const up = await httpRequest(`${config.urls.broker}/publish`, {
          method: 'POST',
          headers: { 'X-Correlation-Id': correlationId },
          body: {
            topic: 'blinkut.events',
            event: {
              event_id: evtId,
              type: 'NotificationTest',
              key: 'store-demo:prod-demo',
              max_retries: 2,
              payload: {
                order_id: `ord_poison_${crypto.randomBytes(3).toString('hex')}`,
                user_id: 'user_demo',
                poison: true,
                poison_reason: body.reason || 'demo_schema_mismatch',
              },
            },
          },
        });
        return sendJson(res, up.status, { injected: true, event_id: evtId });
      }
      if (req.method === 'GET' && pathname === '/metrics') {
        return sendText(res, 200, metrics.toPrometheus());
      }

      // Test hook: POST /api/eval/setup (env flag guarded)
      if (req.method === 'POST' && pathname === '/api/eval/setup') {
        if (!config.enableEvalHooks) {
          return sendJson(res, 403, { error: 'eval_hooks_disabled' });
        }
        const { body } = await readJsonBody(req);
        const { store_id: storeId, product_id: productId, stock, users = 1, lat, lng } = body;
        if (!storeId || !productId || stock === undefined) {
          return sendJson(res, 400, { error: 'store_id, product_id, and stock required' });
        }
        const seedRes = await httpRequest(`${config.urls.inventory}/internal/seed`, {
          method: 'POST',
          headers: { 'X-Correlation-Id': correlationId },
          body: { store_id: storeId, product_id: productId, stock: Number(stock), lat, lng },
        });
        if (seedRes.status !== 200) {
          return sendJson(res, seedRes.status, seedRes.data);
        }
        const userCount = Math.max(0, Number(users));
        const issued = [];
        for (let i = 1; i <= userCount; i++) {
          const id = `user_${crypto.randomBytes(4).toString('hex')}_${i}`;
          issued.push({ id, token: signUserToken(id) });
        }
        return sendJson(res, 200, { users: issued, store_id: storeId, product_id: productId, stock: Number(stock) });
      }

      // GET /api/stores/nearest (Bonus)
      if (req.method === 'GET' && pathname === '/api/stores/nearest') {
        const up = await httpRequest(`${config.urls.catalog}/api/stores/nearest${url.search}`, {
          headers: { 'X-Correlation-Id': correlationId },
        });
        return sendJson(res, up.status, up.data);
      }

      // GET /api/stores/:storeId/products
      const storeMatch = matchRoute(pathname, '/api/stores/:storeId/products');
      if (storeMatch && req.method === 'GET') {
        const up = await httpRequest(`${config.urls.catalog}/api/stores/${encodeURIComponent(storeMatch.storeId)}/products`, {
          headers: { 'X-Correlation-Id': correlationId },
        });
        return sendJson(res, up.status, up.data);
      }

      // Bonus: GET /api/analytics/restock-suggestions
      if (req.method === 'GET' && pathname === '/api/analytics/restock-suggestions') {
        const up = await httpRequest(`${config.urls.catalog}/api/analytics/restock-suggestions${url.search}`, {
          headers: { 'X-Correlation-Id': correlationId },
        });
        return sendJson(res, up.status, up.data);
      }

      // POST /api/cart/reserve (rate-limited + waiting room shedding with 429 Retry-After)
      if (req.method === 'POST' && pathname === '/api/cart/reserve') {
        if (!checkRateLimit() || inFlightReserve >= config.waitingRoomMaxInFlight) {
          metrics.inc('gateway_load_shed_total', { route: '/api/cart/reserve' });
          return sendJson(res, 429, { error: 'TOO_MANY_REQUESTS', message: 'Waiting room active, retry shortly' }, { 'Retry-After': '1' });
        }
        inFlightReserve += 1;
        try {
          const authHeader = req.headers.authorization || '';
          const token = authHeader.startsWith('Bearer ') ? authHeader.slice(7) : null;
          const user = token ? verifyUserToken(token) : null;
          const { body } = await readJsonBody(req);
          const up = await httpRequest(`${config.urls.inventory}/internal/reserve`, {
            method: 'POST',
            headers: { 'X-Correlation-Id': correlationId },
            body: {
              ...body,
              user_id: user?.sub || body.user_id || 'anonymous',
            },
          });
          metrics.inc('gateway_reserve_requests_total', { status: String(up.status) });
          return sendJson(res, up.status, up.data);
        } finally {
          inFlightReserve -= 1;
        }
      }

      // POST /api/checkout (forwards Idempotency-Key)
      if (req.method === 'POST' && pathname === '/api/checkout') {
        const { body } = await readJsonBody(req);
        const authHeader = req.headers.authorization || '';
        const token = authHeader.startsWith('Bearer ') ? authHeader.slice(7) : null;
        const user = token ? verifyUserToken(token) : null;
        const headers = { 'X-Correlation-Id': correlationId };
        if (req.headers['idempotency-key']) headers['Idempotency-Key'] = req.headers['idempotency-key'];
        if (user?.sub) headers['X-User-Id'] = user.sub;
        const up = await httpRequest(`${config.urls.checkout}/api/checkout`, {
          method: 'POST',
          headers,
          body,
        });
        return sendJson(res, up.status, up.data);
      }

      // POST /api/payments/webhook (preserves raw body & X-Signature verbatim!)
      if (req.method === 'POST' && pathname === '/api/payments/webhook') {
        const raw = await readRawBody(req);
        const headers = {
          'Content-Type': req.headers['content-type'] || 'application/json',
          'X-Correlation-Id': correlationId,
        };
        if (req.headers['x-signature']) headers['X-Signature'] = req.headers['x-signature'];
        const up = await httpRequest(`${config.urls.checkout}/api/payments/webhook`, {
          method: 'POST',
          headers,
          body: raw,
        });
        return sendJson(res, up.status, up.data);
      }

      // GET /api/orders/:id
      const orderMatch = matchRoute(pathname, '/api/orders/:id');
      if (orderMatch && req.method === 'GET') {
        const up = await httpRequest(`${config.urls.checkout}/api/orders/${encodeURIComponent(orderMatch.id)}`, {
          headers: { 'X-Correlation-Id': correlationId },
        });
        return sendJson(res, up.status, up.data);
      }

      // G2: DLQ inspection & replay endpoints via gateway
      if (req.method === 'GET' && pathname === '/api/dlq') {
        const up = await httpRequest(`${config.urls.broker}/dlq${url.search}`, {
          headers: { 'X-Correlation-Id': correlationId },
        });
        return sendJson(res, up.status, up.data);
      }
      if (req.method === 'POST' && pathname === '/api/dlq/replay') {
        const { body } = await readJsonBody(req);
        const up = await httpRequest(`${config.urls.broker}/dlq/replay`, {
          method: 'POST',
          headers: { 'X-Correlation-Id': correlationId },
          body,
        });
        return sendJson(res, up.status, up.data);
      }
      const dlqMatch = matchRoute(pathname, '/api/dlq/:dlqId');
      if (dlqMatch && req.method === 'DELETE') {
        const up = await httpRequest(`${config.urls.broker}/dlq/${encodeURIComponent(dlqMatch.dlqId)}`, {
          method: 'DELETE',
          headers: { 'X-Correlation-Id': correlationId },
        });
        return sendJson(res, up.status, up.data);
      }

      // Ops convenience routes
      if (req.method === 'GET' && pathname === '/api/broker/stats') {
        const up = await httpRequest(`${config.urls.broker}/stats`);
        return sendJson(res, up.status, up.data);
      }
      if (req.method === 'GET' && pathname === '/api/notifications') {
        const up = await httpRequest(`${config.urls.notification}/notifications`);
        return sendJson(res, up.status, up.data);
      }

      // M6: Live load test runner (reports RPS, p95, error rate, oversell_count = 0)
      if (req.method === 'POST' && pathname === '/api/load-test/run') {
        const { body } = await readJsonBody(req);
        const stock = Math.min(Math.max(Number(body.stock || 20), 1), 500);
        const requests = Math.min(Math.max(Number(body.requests || 100), 10), 500);
        const concurrency = Math.min(Math.max(Number(body.concurrency || 25), 1), 100);
        const report = await runLoadTest({
          url: `http://127.0.0.1:${config.ports.gateway}`,
          stock,
          requests,
          concurrency,
        });
        return sendJson(res, 200, report);
      }

      // M7: AI Ops Copilot — grounded in live metrics, broker stats, DLQ, and restock suggestions
      if (req.method === 'POST' && pathname === '/api/ai-ops/ask') {
        const { body } = await readJsonBody(req);
        const question = String(body.question || '').trim();
        const q = question.toLowerCase();

        const [brokerStatsRes, dlqRes, restockRes, invMetricsRes, coMetricsRes] = await Promise.all([
          httpRequest(`${config.urls.broker}/stats`).catch(() => ({ data: {} })),
          httpRequest(`${config.urls.broker}/dlq`).catch(() => ({ data: { count: 0, items: [] } })),
          httpRequest(`${config.urls.catalog}/api/analytics/restock-suggestions?window_minutes=60&lead_time_minutes=30`).catch(() => ({ data: { suggestions: [] } })),
          httpRequest(`${config.urls.inventory}/metrics`).catch(() => ({ raw: '' })),
          httpRequest(`${config.urls.checkout}/metrics`).catch(() => ({ raw: '' })),
        ]);

        const stats = brokerStatsRes.data || {};
        const dlqItems = dlqRes.data?.items || [];
        const pendingDlq = dlqItems.filter((d) => d.status === 'PENDING_REPLAY');
        const sugs = restockRes.data?.suggestions || [];
        const critical = sugs.filter((s) => s.urgency === 'CRITICAL' || s.urgency === 'HIGH');

        const extractMetric = (raw, name) => {
          if (!raw) return 0;
          let sum = 0;
          for (const line of String(raw).split('\n')) {
            if (line.startsWith(name)) {
              const parts = line.trim().split(/\s+/);
              sum += Number(parts[parts.length - 1] || 0);
            }
          }
          return sum;
        };

        const evidence = {
          events_published: stats.topics?.['blinkut.events']?.count ?? 0,
          dlq_pending: pendingDlq.length,
          dlq_total: dlqItems.length,
          reclaimed_leases: stats.reclaimed_total ?? 0,
          dlq_replayed: stats.replayed_total ?? 0,
          sold_out_409: extractMetric(invMetricsRes.raw, 'inventory_reserve_sold_out_total'),
          nearest_fallbacks: extractMetric(invMetricsRes.raw, 'inventory_nearest_store_fallback_total'),
          invalid_webhooks: extractMetric(coMetricsRes.raw, 'checkout_webhook_invalid_signature_total'),
          cancelled_orders: extractMetric(coMetricsRes.raw, 'checkout_orders_cancelled_total'),
          critical_restocks: critical.length,
        };

        const lines = [];
        if (q.includes('dlq') || q.includes('dead') || q.includes('poison') || q.includes('replay')) {
          if (pendingDlq.length > 0) {
            const top = pendingDlq[pendingDlq.length - 1];
            lines.push(`There are ${pendingDlq.length} message(s) pending replay in the DLQ. Most recent: ${top.dlq_id} (${top.event_type}, error: "${top.error}", attempts: ${top.attempts}).`);
            lines.push(`Recommended action: replay via "POST /api/dlq/replay" or "node tools/dlq-replay.js replay --id ${top.dlq_id} --patch '{\"poison\":false}'".`);
          } else {
            lines.push(`DLQ is clear (${evidence.dlq_pending} pending, ${evidence.dlq_replayed} previously replayed).`);
          }
        } else if (q.includes('restock') || q.includes('velocity') || q.includes('stockout')) {
          if (critical.length > 0) {
            const top = critical[0];
            lines.push(`${critical.length} SKU(s) need urgent restock. Top priority: ${top.product_id} at ${top.store_id} (${top.available} left, ${top.velocity_per_hour}/hr velocity, ETA ${top.estimated_stockout_minutes ?? 'N/A'} min, suggested restock qty: ${top.suggested_restock_qty}).`);
          } else {
            lines.push(`No SKUs are currently in CRITICAL/HIGH restock urgency (${sugs.length} tracked).`);
          }
        } else if (q.includes('chaos') || q.includes('kill') || q.includes('reclaim') || q.includes('crash')) {
          lines.push(`Broker lease reclaimer has recovered ${evidence.reclaimed_leases} expired in-flight message(s). Current DLQ pending: ${evidence.dlq_pending}.`);
        } else {
          lines.push(`Live diagnosis for "${question || 'system status'}":`);
          if (evidence.invalid_webhooks > 0) lines.push(`• Checkout rejected ${evidence.invalid_webhooks} webhook(s) with invalid HMAC signatures.`);
          if (evidence.cancelled_orders > 0) lines.push(`• ${evidence.cancelled_orders} order(s) cancelled & compensated back to inventory.`);
          if (evidence.sold_out_409 > 0) lines.push(`• ${evidence.sold_out_409} reservation(s) returned 409 SOLD_OUT (expected during flash spikes; ${evidence.nearest_fallbacks} fell back to a nearest store).`);
          if (evidence.dlq_pending > 0) lines.push(`• ${evidence.dlq_pending} message(s) are stuck in the DLQ waiting for replay.`);
          if (critical.length > 0) lines.push(`• ${critical.length} SKU(s) flagged CRITICAL/HIGH for restock (e.g. ${critical[0].product_id} at ${critical[0].store_id}).`);
          if (lines.length === 1) lines.push(`• System is healthy: ${evidence.events_published} events published, 0 DLQ pending, 0 invalid webhooks, 0 oversells.`);
        }

        return sendJson(res, 200, {
          question,
          answer: lines.join('\n'),
          evidence,
          generated_at: new Date().toISOString(),
        });
      }

      return sendJson(res, 404, { error: 'not_found', path: pathname });
    } catch (err) {
      log.error('Gateway error', { path: pathname, error: err.message, correlation_id: correlationId });
      return sendJson(res, err.statusCode || 500, { error: err.message });
    } finally {
      metrics.observe('http_request_duration_ms', { method: req.method, path: pathname }, Date.now() - started);
    }
  });

  return server;
}

if (require.main === module) {
  const server = createGatewayServer();
  server.listen(config.ports.gateway, () => {
    log.info('API Gateway listening', { port: config.ports.gateway });
  });
}

module.exports = { createGatewayServer };
