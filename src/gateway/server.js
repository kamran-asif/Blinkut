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
const { RedisAdapter } = require('../adapters/redis');
const { KafkaAdapter } = require('../adapters/kafka');
const { ElasticsearchAdapter } = require('../adapters/elasticsearch');
const { runRagAgent } = require('../ai/rag-agent');

const redisAdapter = new RedisAdapter();
const kafkaAdapter = new KafkaAdapter();
const esAdapter = new ElasticsearchAdapter();

// Seed baseline product metadata into search adapter (works with Elasticsearch or memory fallback)
[
  { id: 'prod-iphone', product_id: 'prod-iphone', name: 'Festival Flash iPhone 16', category: 'Flash', price_cents: 49900 },
  { id: 'prod-earbuds', product_id: 'prod-earbuds', name: 'Flash ANC Earbuds Pro', category: 'Flash', price_cents: 299900 },
  { id: 'prod-paneer', product_id: 'prod-paneer', name: 'Malai Fresh Paneer', category: 'Dairy', price_cents: 9500 },
  { id: 'prod-milk', product_id: 'prod-milk', name: 'Amul Taaza Toned Milk', category: 'Dairy', price_cents: 2800 },
  { id: 'prod-bread', product_id: 'prod-bread', name: 'Whole Wheat Bread', category: 'Dairy', price_cents: 4500 },
  { id: 'prod-banana', product_id: 'prod-banana', name: 'Fresh Robusta Banana', category: 'Fruits', price_cents: 4200 },
  { id: 'prod-chips', product_id: 'prod-chips', name: 'Classic Salted Chips', category: 'Snacks', price_cents: 2000 },
  { id: 'prod-cola', product_id: 'prod-cola', name: 'Zero Sugar Cola', category: 'Drinks', price_cents: 4000 },
  { id: 'prod-choco', product_id: 'prod-choco', name: 'Silk Milk Chocolate', category: 'Sweets', price_cents: 17500 },
  { id: 'prod-noodles', product_id: 'prod-noodles', name: 'Instant Masala Noodles', category: 'Breakfast', price_cents: 5600 },
].forEach((doc) => esAdapter.indexDocument(doc.id, doc).catch(() => {}));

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

      // Scale stack status (Redis, Apache Kafka, Elasticsearch, RAG Agentic AI)
      if (req.method === 'GET' && pathname === '/api/scale/status') {
        return sendJson(res, 200, {
          adapters: [
            redisAdapter.status(),
            kafkaAdapter.status(),
            esAdapter.status(),
            { component: 'langgraph-rag-agent', mode: 'in-process-graph-active', python_service: 'services/ai-agent/agent.py' },
          ],
          scale_compose: 'docker-compose.scale.yml',
        });
      }

      // Elasticsearch full-text product search (with automatic local fallback)
      if (req.method === 'GET' && pathname === '/api/search') {
        const q = url.searchParams.get('q') || '';
        const limit = Math.min(Math.max(Number(url.searchParams.get('limit') || 20), 1), 50);
        const result = await esAdapter.search(q, { limit });
        return sendJson(res, 200, result);
      }

      // M7: Agentic RAG AI Ops Copilot (multi-node LangGraph-style state graph)
      if (req.method === 'POST' && pathname === '/api/ai-ops/ask') {
        const { body } = await readJsonBody(req);
        const result = await runRagAgent({
          question: body.question,
          urls: config.urls,
        });
        return sendJson(res, 200, result);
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
