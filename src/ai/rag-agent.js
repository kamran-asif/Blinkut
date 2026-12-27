'use strict';

/**
 * RAG + LangGraph-style Agentic AI Ops Pipeline (zero external deps).
 *
 * Executes a deterministic multi-node state graph:
 *   1. classify_intent       -> identifies incident / DLQ / restock / scaling / architecture query
 *   2. retrieve_rag_docs     -> BM25-like retrieval over ARCHITECTURE.md, docs/events.md, docs/openapi.yaml
 *   3. gather_live_telemetry -> queries live broker stats, DLQ, Prometheus metrics, and restock velocity
 *   4. synthesize_diagnosis  -> grounds answer in both retrieved RAG chunks and live telemetry
 *   5. recommend_actions     -> emits concrete executable remediation commands
 */

const fs = require('fs');
const path = require('path');
const { httpRequest } = require('../shared/http');

const ROOT = path.join(__dirname, '..', '..');

function loadKnowledgeBase() {
  const files = [
    { id: 'ARCHITECTURE.md', file: path.join(ROOT, 'ARCHITECTURE.md') },
    { id: 'docs/events.md', file: path.join(ROOT, 'docs', 'events.md') },
    { id: 'docs/openapi.yaml', file: path.join(ROOT, 'docs', 'openapi.yaml') },
  ];
  const chunks = [];
  for (const f of files) {
    if (!fs.existsSync(f.file)) continue;
    const text = fs.readFileSync(f.file, 'utf8');
    const parts = text.split(/\n#{1,3}\s+/).filter((p) => p.trim().length > 20);
    parts.forEach((p, idx) => {
      const firstLine = p.split('\n')[0].trim().slice(0, 80);
      chunks.push({
        source: `${f.id}#section-${idx + 1}`,
        title: firstLine,
        text: p.trim().slice(0, 500),
        tokens: new Set(p.toLowerCase().replace(/[^a-z0-9_]+/g, ' ').split(/\s+/).filter((t) => t.length > 2)),
      });
    });
  }
  return chunks;
}

const KB_CHUNKS = loadKnowledgeBase();

function extractMetric(raw, name) {
  if (!raw) return 0;
  let sum = 0;
  for (const line of String(raw).split('\n')) {
    if (line.startsWith(name)) {
      const parts = line.trim().split(/\s+/);
      sum += Number(parts[parts.length - 1] || 0);
    }
  }
  return sum;
}

// Node 1: classify_intent
async function nodeClassifyIntent(state) {
  const q = state.question.toLowerCase();
  let intent = 'incident_diagnosis';
  if (q.includes('dlq') || q.includes('dead') || q.includes('poison') || q.includes('replay')) intent = 'dlq_triage';
  else if (q.includes('restock') || q.includes('velocity') || q.includes('stockout')) intent = 'restock_planning';
  else if (q.includes('scale') || q.includes('10x') || q.includes('kafka') || q.includes('redis') || q.includes('elastic')) intent = 'scaling_architecture';
  else if (q.includes('chaos') || q.includes('kill') || q.includes('crash') || q.includes('reclaim')) intent = 'chaos_recovery';
  state.intent = intent;
  state.trace.push({ node: 'classify_intent', output: { intent } });
  return state;
}

// Node 2: retrieve_rag_docs
async function nodeRetrieveRagDocs(state) {
  const qTokens = state.question
    .toLowerCase()
    .replace(/[^a-z0-9_]+/g, ' ')
    .split(/\s+/)
    .filter((t) => t.length > 2);
  const scored = KB_CHUNKS.map((chunk) => {
    let score = 0;
    for (const tok of qTokens) {
      if (chunk.tokens.has(tok)) score += 1;
    }
    return { source: chunk.source, title: chunk.title, snippet: chunk.text.slice(0, 220), score };
  })
    .filter((c) => c.score > 0)
    .sort((a, b) => b.score - a.score)
    .slice(0, 3);

  state.rag_sources = scored;
  state.trace.push({ node: 'retrieve_rag_docs', output: { retrieved: scored.length, sources: scored.map((s) => s.source) } });
  return state;
}

// Node 3: gather_live_telemetry
async function nodeGatherTelemetry(state, urls) {
  const [brokerStatsRes, dlqRes, restockRes, invMetricsRes, coMetricsRes] = await Promise.all([
    httpRequest(`${urls.broker}/stats`).catch(() => ({ data: {} })),
    httpRequest(`${urls.broker}/dlq`).catch(() => ({ data: { count: 0, items: [] } })),
    httpRequest(`${urls.catalog}/api/analytics/restock-suggestions?window_minutes=60&lead_time_minutes=30`).catch(() => ({ data: { suggestions: [] } })),
    httpRequest(`${urls.inventory}/metrics`).catch(() => ({ raw: '' })),
    httpRequest(`${urls.checkout}/metrics`).catch(() => ({ raw: '' })),
  ]);

  const stats = brokerStatsRes.data || {};
  const dlqItems = dlqRes.data?.items || [];
  const pendingDlq = dlqItems.filter((d) => d.status === 'PENDING_REPLAY');
  const sugs = restockRes.data?.suggestions || [];
  const critical = sugs.filter((s) => s.urgency === 'CRITICAL' || s.urgency === 'HIGH');

  state.evidence = {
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
  state.pendingDlq = pendingDlq;
  state.criticalRestocks = critical;
  state.trace.push({ node: 'gather_live_telemetry', output: { events: state.evidence.events_published, dlq_pending: state.evidence.dlq_pending } });
  return state;
}

// Node 4: synthesize_diagnosis
async function nodeSynthesizeDiagnosis(state) {
  const e = state.evidence;
  const lines = [`[Agentic RAG · intent=${state.intent}]`];

  if (state.intent === 'dlq_triage') {
    if (state.pendingDlq.length > 0) {
      const top = state.pendingDlq[state.pendingDlq.length - 1];
      lines.push(`• ${state.pendingDlq.length} message(s) pending in DLQ. Latest: ${top.dlq_id} (${top.event_type}, error="${top.error}", attempts=${top.attempts}).`);
    } else {
      lines.push(`• DLQ is clear (${e.dlq_pending} pending, ${e.dlq_replayed} replayed previously).`);
    }
  } else if (state.intent === 'restock_planning') {
    if (state.criticalRestocks.length > 0) {
      const top = state.criticalRestocks[0];
      lines.push(`• ${state.criticalRestocks.length} SKU(s) urgent. Top: ${top.product_id} @ ${top.store_id} (${top.available} left, ${top.velocity_per_hour}/hr, ETA ${top.estimated_stockout_minutes ?? 'N/A'} min, restock ${top.suggested_restock_qty}).`);
    } else {
      lines.push('• No SKUs currently flagged CRITICAL/HIGH for restock.');
    }
  } else if (state.intent === 'scaling_architecture') {
    lines.push('• Pluggable scale stack ready via docker-compose.scale.yml: Redis 7 (cache & rate limit), Apache Kafka (partitioned event bus), Elasticsearch 8 (catalog/log search), and Python LangGraph RAG Agent.');
    lines.push(`• Current live throughput state: ${e.events_published} events published, ${e.sold_out_409} 409s, ${e.nearest_fallbacks} nearest-store fallbacks.`);
  } else if (state.intent === 'chaos_recovery') {
    lines.push(`• Broker visibility-timeout reclaimer recovered ${e.reclaimed_leases} expired in-flight message(s). DLQ pending: ${e.dlq_pending}.`);
  } else {
    if (e.invalid_webhooks > 0) lines.push(`• Checkout rejected ${e.invalid_webhooks} webhook(s) with invalid HMAC signatures.`);
    if (e.cancelled_orders > 0) lines.push(`• ${e.cancelled_orders} order(s) cancelled and compensated back to inventory.`);
    if (e.sold_out_409 > 0) lines.push(`• ${e.sold_out_409} reservation(s) returned 409 SOLD_OUT during flash spike (${e.nearest_fallbacks} fulfilled via nearest-store fallback).`);
    if (e.dlq_pending > 0) lines.push(`• ${e.dlq_pending} poison message(s) waiting in DLQ.`);
    if (state.criticalRestocks.length > 0) lines.push(`• ${state.criticalRestocks.length} SKU(s) in CRITICAL/HIGH restock state.`);
    if (lines.length === 1) lines.push(`• All systems healthy: ${e.events_published} events published, 0 DLQ pending, 0 invalid webhooks, 0 oversells.`);
  }

  if (state.rag_sources.length > 0) {
    lines.push(`• Grounded in docs: ${state.rag_sources.map((s) => s.source).join(', ')}`);
  }

  state.answer = lines.join('\n');
  state.trace.push({ node: 'synthesize_diagnosis', output: { lines: lines.length } });
  return state;
}

// Node 5: recommend_actions
async function nodeRecommendActions(state) {
  const actions = [];
  if (state.evidence.dlq_pending > 0) {
    actions.push('node tools/dlq-replay.js replay --all --patch \'{"poison":false}\'');
  }
  if (state.evidence.critical_restocks > 0) {
    actions.push('GET /api/analytics/restock-suggestions?window_minutes=60&lead_time_minutes=30');
  }
  if (state.intent === 'scaling_architecture') {
    actions.push('docker compose -f docker-compose.scale.yml up --build');
  }
  if (!actions.length) {
    actions.push('node tools/load-test.js --stock 25 --requests 200 --concurrency 40');
    actions.push('node tools/chaos-test.js');
  }
  state.recommended_actions = actions;
  state.trace.push({ node: 'recommend_actions', output: { count: actions.length } });
  return state;
}

async function runRagAgent({ question, urls }) {
  let state = {
    question: String(question || 'system health status').trim(),
    intent: null,
    rag_sources: [],
    evidence: {},
    pendingDlq: [],
    criticalRestocks: [],
    answer: '',
    recommended_actions: [],
    trace: [],
  };

  state = await nodeClassifyIntent(state);
  state = await nodeRetrieveRagDocs(state);
  state = await nodeGatherTelemetry(state, urls);
  state = await nodeSynthesizeDiagnosis(state);
  state = await nodeRecommendActions(state);

  return {
    engine: 'blinkut-agentic-rag-graph-v1',
    question: state.question,
    intent: state.intent,
    answer: state.answer,
    evidence: state.evidence,
    rag_sources: state.rag_sources,
    recommended_actions: state.recommended_actions,
    agent_trace: state.trace,
    generated_at: new Date().toISOString(),
  };
}

module.exports = { runRagAgent };
