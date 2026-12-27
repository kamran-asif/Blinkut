'use strict';

const fs = require('fs');
const path = require('path');
const http = require('http');
const crypto = require('crypto');
const config = require('../shared/config');
const { createLogger } = require('../shared/logger');
const { MetricsRegistry } = require('../shared/metrics');
const { makeCorrelationId, readJsonBody, sendJson, sendText, matchRoute } = require('../shared/http');

const log = createLogger('broker');
const metrics = new MetricsRegistry('broker');

const STATE_FILE = path.join(config.dataDir, 'broker-state.json');

const state = {
  // topic -> array of events (append-only ordered log)
  topics: {},
  // dedup set: event_id -> true
  seenEventIds: {},
  // `${topic}::${group}` -> { cursor, pending: { [eventId]: { eventId, consumerId, deliveredAt, attempts, visibilityTimeoutMs, lastError } }, acked: { [eventId]: ts }, requeue: [eventId] }
  groups: {},
  // array of DLQ records
  dlq: [],
  // stats
  reclaimedTotal: 0,
  replayedTotal: 0,
};

function ensureDir(dir) {
  fs.mkdirSync(dir, { recursive: true });
}

let savePending = false;
function persistState(sync = false) {
  ensureDir(config.dataDir);
  const doWrite = () => {
    const tmp = `${STATE_FILE}.tmp`;
    fs.writeFileSync(tmp, JSON.stringify(state));
    fs.renameSync(tmp, STATE_FILE);
  };
  if (sync) {
    doWrite();
    return;
  }
  if (savePending) return;
  savePending = true;
  setImmediate(() => {
    savePending = false;
    try {
      doWrite();
    } catch (err) {
      log.error('Failed to persist broker state', { error: err.message });
    }
  });
}

function loadState() {
  if (!fs.existsSync(STATE_FILE)) return;
  try {
    const raw = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
    Object.assign(state, raw);
    log.info('Loaded broker state from disk', {
      topics: Object.keys(state.topics).length,
      dlqCount: state.dlq.length,
    });
  } catch (err) {
    log.error('Failed to load broker state, starting fresh', { error: err.message });
  }
}

function getGroup(topic, group) {
  const key = `${topic}::${group}`;
  if (!state.groups[key]) {
    state.groups[key] = {
      topic,
      group,
      cursor: 0,
      pending: {},
      acked: {},
      requeue: [],
    };
  }
  return state.groups[key];
}

function findEvent(topic, eventId) {
  const list = state.topics[topic] || [];
  return list.find((e) => e.event_id === eventId) || null;
}

function moveToDlq(topic, groupName, event, pendingEntry, reason, errorMsg) {
  const dlqEntry = {
    dlq_id: `dlq_${crypto.randomBytes(6).toString('hex')}`,
    topic,
    group: groupName,
    event_id: event.event_id,
    event_type: event.type,
    key: event.key || null,
    attempts: pendingEntry.attempts,
    max_retries: event.max_retries || config.broker.maxRetries,
    reason,
    error: errorMsg || pendingEntry.lastError || 'unknown_error',
    last_consumer_id: pendingEntry.consumerId || null,
    failed_at: new Date().toISOString(),
    status: 'PENDING_REPLAY',
    replay_count: 0,
    replayed_at: null,
    event,
  };
  state.dlq.push(dlqEntry);
  metrics.inc('broker_dlq_messages_total', { topic, group: groupName });
  log.warn('Moved message to DLQ', {
    dlq_id: dlqEntry.dlq_id,
    topic,
    group: groupName,
    event_id: event.event_id,
    attempts: dlqEntry.attempts,
    reason,
    error: dlqEntry.error,
  });
  return dlqEntry;
}

function reclaimExpired() {
  const now = Date.now();
  let changed = false;
  for (const grp of Object.values(state.groups)) {
    const pendingEntries = Object.values(grp.pending);
    for (const p of pendingEntries) {
      const timeout = p.visibilityTimeoutMs || config.broker.visibilityTimeoutMs;
      if (now - p.deliveredAt >= timeout) {
        const event = findEvent(grp.topic, p.eventId);
        delete grp.pending[p.eventId];
        changed = true;
        if (!event) continue;

        const maxRetries = event.max_retries || config.broker.maxRetries;
        if (p.attempts >= maxRetries) {
          moveToDlq(grp.topic, grp.group, event, p, 'max_retries_exceeded_visibility_timeout', p.lastError || 'consumer_timeout_or_crash');
        } else {
          grp.requeue.push(p.eventId);
          state.reclaimedTotal += 1;
          metrics.inc('broker_reclaimed_total', { topic: grp.topic, group: grp.group });
          log.warn('Reclaimed expired in-flight message for retry', {
            topic: grp.topic,
            group: grp.group,
            event_id: p.eventId,
            previous_consumer: p.consumerId,
            attempts: p.attempts,
            max_retries: maxRetries,
          });
        }
      }
    }
  }
  if (changed) persistState(true);
}

function handlePublish(body, correlationId) {
  const topic = body.topic || 'blinkut.events';
  const events = Array.isArray(body.events) ? body.events : [body.event || body];
  if (!state.topics[topic]) state.topics[topic] = [];

  const published = [];
  for (const rawEv of events) {
    const eventId = rawEv.event_id || `evt_${crypto.randomBytes(8).toString('hex')}`;
    if (state.seenEventIds[eventId]) {
      published.push({ event_id: eventId, deduplicated: true });
      continue;
    }
    const seq = state.topics[topic].length + 1;
    const event = {
      ...rawEv,
      event_id: eventId,
      topic,
      seq,
      partition: rawEv.key ? Math.abs(hashStr(String(rawEv.key))) % 4 : 0,
      correlation_id: rawEv.correlation_id || correlationId,
      published_at: new Date().toISOString(),
    };
    state.topics[topic].push(event);
    state.seenEventIds[eventId] = true;
    metrics.inc('broker_published_total', { topic, type: event.type || 'unknown' });
    published.push({ event_id: eventId, seq, partition: event.partition, deduplicated: false });
  }
  persistState(true);
  return { topic, published };
}

function hashStr(s) {
  let h = 0;
  for (let i = 0; i < s.length; i++) {
    h = (h * 31 + s.charCodeAt(i)) | 0;
  }
  return h;
}

function handleConsume(body) {
  const topic = body.topic || 'blinkut.events';
  const groupName = body.group || 'default';
  const consumerId = body.consumer_id || `consumer_${process.pid}`;
  const visibilityTimeoutMs = Number(body.visibility_timeout_ms || config.broker.visibilityTimeoutMs);
  const maxBatch = Math.min(Math.max(Number(body.limit || 1), 1), 50);

  reclaimExpired();

  const events = state.topics[topic] || [];
  const grp = getGroup(topic, groupName);
  const delivered = [];

  // 1. Deliver reclaimed / replayed messages first
  while (delivered.length < maxBatch && grp.requeue.length > 0) {
    const eventId = grp.requeue.shift();
    if (grp.acked[eventId] || grp.pending[eventId]) continue;
    const event = findEvent(topic, eventId);
    if (!event) continue;
    const prevAttempts = (grp.attemptsHistory && grp.attemptsHistory[eventId]) || 0;
    const attempts = prevAttempts + 1;
    grp.attemptsHistory = grp.attemptsHistory || {};
    grp.attemptsHistory[eventId] = attempts;

    grp.pending[eventId] = {
      eventId,
      consumerId,
      deliveredAt: Date.now(),
      attempts,
      visibilityTimeoutMs,
      lastError: null,
    };
    delivered.push({ ...event, _delivery: { group: groupName, consumer_id: consumerId, attempt: attempts, redelivered: true } });
    metrics.inc('broker_delivered_total', { topic, group: groupName, redelivered: 'true' });
  }

  // 2. Deliver new events in sequence order
  while (delivered.length < maxBatch && grp.cursor < events.length) {
    const event = events[grp.cursor];
    grp.cursor += 1;
    if (grp.acked[event.event_id] || grp.pending[event.event_id]) continue;

    grp.attemptsHistory = grp.attemptsHistory || {};
    const attempts = (grp.attemptsHistory[event.event_id] || 0) + 1;
    grp.attemptsHistory[event.event_id] = attempts;

    grp.pending[event.event_id] = {
      eventId: event.event_id,
      consumerId,
      deliveredAt: Date.now(),
      attempts,
      visibilityTimeoutMs,
      lastError: null,
    };
    delivered.push({ ...event, _delivery: { group: groupName, consumer_id: consumerId, attempt: attempts, redelivered: attempts > 1 } });
    metrics.inc('broker_delivered_total', { topic, group: groupName, redelivered: attempts > 1 ? 'true' : 'false' });
  }

  if (delivered.length > 0) persistState(true);
  return { topic, group: groupName, consumer_id: consumerId, messages: delivered };
}

function handleAck(body) {
  const { topic = 'blinkut.events', group = 'default', event_id: eventId } = body;
  const grp = getGroup(topic, group);
  const wasPending = Boolean(grp.pending[eventId]);
  delete grp.pending[eventId];
  grp.acked[eventId] = new Date().toISOString();
  metrics.inc('broker_acked_total', { topic, group });
  persistState(true);
  return { ok: true, event_id: eventId, was_pending: wasPending };
}

function handleNack(body) {
  const {
    topic = 'blinkut.events',
    group = 'default',
    event_id: eventId,
    error = 'processing_failed',
    send_to_dlq: forceDlq = false,
  } = body;
  const grp = getGroup(topic, group);
  const pending = grp.pending[eventId] || {
    eventId,
    consumerId: body.consumer_id || 'unknown',
    deliveredAt: Date.now(),
    attempts: (grp.attemptsHistory && grp.attemptsHistory[eventId]) || 1,
    visibilityTimeoutMs: config.broker.visibilityTimeoutMs,
  };
  pending.lastError = error;
  delete grp.pending[eventId];

  const event = findEvent(topic, eventId);
  if (!event) {
    return { ok: false, error: 'event_not_found' };
  }

  const maxRetries = event.max_retries || config.broker.maxRetries;
  if (forceDlq || pending.attempts >= maxRetries) {
    const dlqEntry = moveToDlq(
      topic,
      group,
      event,
      pending,
      forceDlq ? 'forced_dlq' : 'max_retries_exceeded',
      error
    );
    persistState(true);
    return { ok: true, event_id: eventId, action: 'moved_to_dlq', dlq_id: dlqEntry.dlq_id };
  }

  grp.requeue.push(eventId);
  metrics.inc('broker_retried_total', { topic, group });
  persistState(true);
  return { ok: true, event_id: eventId, action: 'requeued', attempts: pending.attempts, max_retries: maxRetries };
}

function handleDlqReplay(body) {
  const { dlq_id: singleId, dlq_ids: ids, topic, group, reset_attempts: resetAttempts = true, patch_payload: patchPayload } = body;
  const idSet = new Set(Array.isArray(ids) ? ids : singleId ? [singleId] : []);

  const candidates = state.dlq.filter((entry) => {
    if (entry.status !== 'PENDING_REPLAY' && idSet.size === 0) return false;
    if (idSet.size > 0 && !idSet.has(entry.dlq_id)) return false;
    if (topic && entry.topic !== topic) return false;
    if (group && entry.group !== group) return false;
    return true;
  });

  const replayed = [];
  for (const entry of candidates) {
    const grp = getGroup(entry.topic, entry.group);
    const event = findEvent(entry.topic, entry.event_id);
    if (!event) continue;

    if (patchPayload && typeof patchPayload === 'object') {
      event.payload = { ...(event.payload || {}), ...patchPayload };
      entry.event = event;
    }

    // Clear acked status if present so it can be reprocessed, and reset retry counter
    delete grp.acked[entry.event_id];
    delete grp.pending[entry.event_id];
    if (resetAttempts) {
      grp.attemptsHistory = grp.attemptsHistory || {};
      grp.attemptsHistory[entry.event_id] = 0;
    }
    if (!grp.requeue.includes(entry.event_id)) {
      grp.requeue.push(entry.event_id);
    }

    entry.status = 'REPLAYED';
    entry.replay_count = (entry.replay_count || 0) + 1;
    entry.replayed_at = new Date().toISOString();
    state.replayedTotal += 1;
    metrics.inc('broker_dlq_replayed_total', { topic: entry.topic, group: entry.group });
    replayed.push({ dlq_id: entry.dlq_id, event_id: entry.event_id, topic: entry.topic, group: entry.group });
  }

  if (replayed.length > 0) persistState(true);
  log.info('DLQ replay executed', { count: replayed.length, filter: { singleId, topic, group } });
  return { replayed_count: replayed.length, replayed };
}

function getStats() {
  const topics = {};
  for (const [name, list] of Object.entries(state.topics)) {
    topics[name] = { count: list.length };
  }
  const groups = {};
  for (const [key, grp] of Object.entries(state.groups)) {
    const total = (state.topics[grp.topic] || []).length;
    const ackedCount = Object.keys(grp.acked).length;
    const pendingCount = Object.keys(grp.pending).length;
    groups[key] = {
      topic: grp.topic,
      group: grp.group,
      total_events: total,
      cursor: grp.cursor,
      acked: ackedCount,
      pending_in_flight: pendingCount,
      requeued: grp.requeue.length,
      lag: Math.max(0, total - ackedCount),
      pending_details: Object.values(grp.pending),
    };
  }
  return {
    topics,
    groups,
    dlq_total: state.dlq.length,
    dlq_pending: state.dlq.filter((d) => d.status === 'PENDING_REPLAY').length,
    reclaimed_total: state.reclaimedTotal,
    replayed_total: state.replayedTotal,
  };
}

function createBrokerServer() {
  loadState();
  const reclaimTimer = setInterval(reclaimExpired, config.broker.reclaimIntervalMs);
  reclaimTimer.unref();

  const server = http.createServer(async (req, res) => {
    const started = Date.now();
    const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
    const pathname = url.pathname;
    const correlationId = makeCorrelationId(req.headers['x-correlation-id']);

    try {
      if (req.method === 'GET' && pathname === '/health') {
        return sendJson(res, 200, { status: 'ok', service: 'broker' });
      }
      if (req.method === 'GET' && pathname === '/metrics') {
        const stats = getStats();
        metrics.setGauge('broker_dlq_pending', {}, stats.dlq_pending);
        metrics.setGauge('broker_reclaimed_events', {}, stats.reclaimed_total);
        return sendText(res, 200, metrics.toPrometheus());
      }
      if (req.method === 'GET' && pathname === '/stats') {
        return sendJson(res, 200, getStats());
      }
      if (req.method === 'POST' && pathname === '/publish') {
        const { body } = await readJsonBody(req);
        return sendJson(res, 201, handlePublish(body, correlationId));
      }
      if (req.method === 'POST' && pathname === '/consume') {
        const { body } = await readJsonBody(req);
        return sendJson(res, 200, handleConsume(body));
      }
      if (req.method === 'POST' && pathname === '/ack') {
        const { body } = await readJsonBody(req);
        return sendJson(res, 200, handleAck(body));
      }
      if (req.method === 'POST' && pathname === '/nack') {
        const { body } = await readJsonBody(req);
        return sendJson(res, 200, handleNack(body));
      }
      if (req.method === 'GET' && pathname === '/dlq') {
        const topic = url.searchParams.get('topic');
        const group = url.searchParams.get('group');
        const status = url.searchParams.get('status');
        let items = state.dlq;
        if (topic) items = items.filter((d) => d.topic === topic);
        if (group) items = items.filter((d) => d.group === group);
        if (status) items = items.filter((d) => d.status === status);
        return sendJson(res, 200, { count: items.length, items });
      }
      const dlqMatch = matchRoute(pathname, '/dlq/:dlqId');
      if (dlqMatch && req.method === 'GET') {
        const item = state.dlq.find((d) => d.dlq_id === dlqMatch.dlqId);
        if (!item) return sendJson(res, 404, { error: 'dlq_entry_not_found' });
        return sendJson(res, 200, item);
      }
      if (dlqMatch && req.method === 'DELETE') {
        const idx = state.dlq.findIndex((d) => d.dlq_id === dlqMatch.dlqId);
        if (idx === -1) return sendJson(res, 404, { error: 'dlq_entry_not_found' });
        const [removed] = state.dlq.splice(idx, 1);
        persistState(true);
        return sendJson(res, 200, { deleted: true, dlq_id: removed.dlq_id });
      }
      if (req.method === 'POST' && pathname === '/dlq/replay') {
        const { body } = await readJsonBody(req);
        return sendJson(res, 200, handleDlqReplay(body));
      }
      const topicMatch = matchRoute(pathname, '/topics/:topic/events');
      if (topicMatch && req.method === 'GET') {
        const fromSeq = Number(url.searchParams.get('from_seq') || 0);
        const events = (state.topics[topicMatch.topic] || []).filter((e) => e.seq > fromSeq);
        return sendJson(res, 200, { topic: topicMatch.topic, count: events.length, events });
      }
      if (req.method === 'POST' && pathname === '/admin/reset') {
        state.topics = {};
        state.seenEventIds = {};
        state.groups = {};
        state.dlq = [];
        state.reclaimedTotal = 0;
        state.replayedTotal = 0;
        persistState(true);
        return sendJson(res, 200, { reset: true });
      }

      return sendJson(res, 404, { error: 'not_found', path: pathname });
    } catch (err) {
      log.error('Broker request error', { path: pathname, error: err.message, correlation_id: correlationId });
      return sendJson(res, err.statusCode || 500, { error: err.message });
    } finally {
      metrics.observe('http_request_duration_ms', { method: req.method }, Date.now() - started);
    }
  });

  server.on('close', () => clearInterval(reclaimTimer));
  return server;
}

if (require.main === module) {
  const server = createBrokerServer();
  server.listen(config.ports.broker, () => {
    log.info('Broker listening', { port: config.ports.broker, data_dir: config.dataDir });
  });
}

module.exports = { createBrokerServer };
