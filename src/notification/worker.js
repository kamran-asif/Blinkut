'use strict';

const fs = require('fs');
const path = require('path');
const http = require('http');
const config = require('../shared/config');
const { createLogger } = require('../shared/logger');
const { MetricsRegistry } = require('../shared/metrics');
const { BrokerClient } = require('../broker/client');
const { sendJson, sendText } = require('../shared/http');

const log = createLogger('notification');
const metrics = new MetricsRegistry('notification');
const broker = new BrokerClient();

const CONSUMER_GROUP = process.env.NOTIFICATION_GROUP || 'notification-worker';
const CONSUMER_ID = process.env.CONSUMER_ID || `notif_${process.pid}`;
const STATE_FILE = path.join(config.dataDir, 'notifications.json');

const state = {
  delivered: [], // array of { event_id, type, order_id, user_id, consumer_id, attempt, delivered_at, payload }
  processedIds: {}, // event_id -> true (idempotency across restarts/replays!)
  inFlightEventId: null,
};

function loadState() {
  if (!fs.existsSync(STATE_FILE)) return;
  try {
    const raw = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
    state.delivered = raw.delivered || [];
    state.processedIds = raw.processedIds || {};
  } catch (err) {
    log.error('Failed to load notification state', { error: err.message });
  }
}

function persistState() {
  fs.mkdirSync(config.dataDir, { recursive: true });
  const tmp = `${STATE_FILE}.tmp`;
  fs.writeFileSync(tmp, JSON.stringify(state));
  fs.renameSync(tmp, STATE_FILE);
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function processMessage(msg) {
  const payload = msg.payload || {};
  state.inFlightEventId = msg.event_id;

  // Reload persisted processedIds so multiple/restarted consumers stay strictly idempotent
  loadState();
  if (state.processedIds[msg.event_id]) {
    log.info('Skipping duplicate event (idempotent)', { event_id: msg.event_id, consumer_id: CONSUMER_ID });
    await broker.ack({ topic: 'blinkut.events', group: CONSUMER_GROUP, eventId: msg.event_id });
    state.inFlightEventId = null;
    metrics.inc('notification_deduplicated_total');
    return;
  }

  // G2: Poison pill simulation for DLQ testing
  if (payload.poison === true) {
    const errMsg = payload.poison_reason || 'poison_pill_validation_error';
    log.warn('Poison message failed processing, nacking', {
      event_id: msg.event_id,
      attempt: msg._delivery?.attempt,
      error: errMsg,
      consumer_id: CONSUMER_ID,
    });
    metrics.inc('notification_failed_total');
    await broker.nack({
      topic: 'blinkut.events',
      group: CONSUMER_GROUP,
      eventId: msg.event_id,
      error: errMsg,
    });
    state.inFlightEventId = null;
    return;
  }

  // G1: Chaos delay hook — allows chaos test to SIGKILL this worker mid-flight before ack!
  const chaosDelayMs = Number(payload.chaos_delay_ms || process.env.CHAOS_PROCESS_DELAY_MS || 0);
  if (chaosDelayMs > 0 && (!msg._delivery?.redelivered || payload.chaos_delay_always)) {
    log.info('Processing event (mid-flight)', {
      event_id: msg.event_id,
      consumer_id: CONSUMER_ID,
      attempt: msg._delivery?.attempt,
      chaos_delay_ms: chaosDelayMs,
    });
    await sleep(chaosDelayMs);
  }

  // Only emit notification records for interesting business events (ack all others)
  const interesting = new Set(['OrderCreated', 'OrderConfirmed', 'OrderCancelled', 'NotificationTest']);
  if (interesting.has(msg.type)) {
    const rec = {
      event_id: msg.event_id,
      type: msg.type,
      order_id: payload.order_id || null,
      user_id: payload.user_id || null,
      store_id: payload.store_id || null,
      product_id: payload.product_id || null,
      consumer_id: CONSUMER_ID,
      attempt: msg._delivery?.attempt || 1,
      redelivered: Boolean(msg._delivery?.redelivered),
      delivered_at: new Date().toISOString(),
      payload,
    };
    state.delivered.push(rec);
    metrics.inc('notification_delivered_total', { type: msg.type });
    log.info('Notification delivered', {
      event_id: msg.event_id,
      type: msg.type,
      consumer_id: CONSUMER_ID,
      attempt: rec.attempt,
      redelivered: rec.redelivered,
    });
  }

  state.processedIds[msg.event_id] = true;
  persistState();
  await broker.ack({ topic: 'blinkut.events', group: CONSUMER_GROUP, eventId: msg.event_id });
  state.inFlightEventId = null;
}

let polling = false;
async function pollLoop() {
  if (polling) return;
  polling = true;
  try {
    const res = await broker.consume({
      topic: 'blinkut.events',
      group: CONSUMER_GROUP,
      consumerId: CONSUMER_ID,
      limit: 5,
      visibilityTimeoutMs: Number(process.env.NOTIFICATION_VISIBILITY_TIMEOUT_MS || config.broker.visibilityTimeoutMs),
    });
    if (res.status === 200 && Array.isArray(res.data?.messages)) {
      for (const msg of res.data.messages) {
        await processMessage(msg);
      }
    }
  } catch {
    // Broker momentarily unreachable
  } finally {
    polling = false;
  }
}

function createNotificationServer() {
  loadState();
  const timer = setInterval(pollLoop, 100);
  timer.unref();

  const server = http.createServer((req, res) => {
    const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
    if (req.method === 'GET' && url.pathname === '/health') {
      return sendJson(res, 200, {
        status: 'ok',
        service: 'notification',
        consumer_id: CONSUMER_ID,
        in_flight_event_id: state.inFlightEventId,
      });
    }
    if (req.method === 'GET' && url.pathname === '/metrics') {
      return sendText(res, 200, metrics.toPrometheus());
    }
    if (req.method === 'GET' && url.pathname === '/notifications') {
      loadState();
      return sendJson(res, 200, {
        count: state.delivered.length,
        consumer_id: CONSUMER_ID,
        items: state.delivered,
      });
    }
    if (req.method === 'POST' && url.pathname === '/internal/admin/reset') {
      state.delivered = [];
      state.processedIds = {};
      state.inFlightEventId = null;
      persistState();
      return sendJson(res, 200, { reset: true });
    }
    return sendJson(res, 404, { error: 'not_found' });
  });

  server.on('close', () => clearInterval(timer));
  return server;
}

if (require.main === module) {
  const server = createNotificationServer();
  server.listen(config.ports.notification, () => {
    log.info('Notification worker listening', {
      port: config.ports.notification,
      consumer_id: CONSUMER_ID,
      group: CONSUMER_GROUP,
    });
  });
}

module.exports = { createNotificationServer };
