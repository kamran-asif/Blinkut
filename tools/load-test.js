#!/usr/bin/env node
'use strict';

/**
 * M6: Reproducible Load Test Script (zero external dependencies).
 *
 * Fires concurrent reservation requests against ONE hot product at ONE store,
 * reports RPS, p50/p95/p99 latency, status breakdown, error rate, and oversell_count.
 *
 * Usage:
 *   node tools/load-test.js [--url http://127.0.0.1:3000] [--stock 25] [--requests 200] [--concurrency 40]
 */

const BASE_URL = (process.env.GATEWAY_URL || 'http://127.0.0.1:3000').replace(/\/$/, '');

function parseArgs(argv) {
  const args = {};
  for (let i = 0; i < argv.length; i++) {
    if (argv[i].startsWith('--')) {
      const k = argv[i].slice(2);
      args[k] = argv[i + 1] && !argv[i + 1].startsWith('--') ? argv[++i] : true;
    }
  }
  return args;
}

function percentile(sorted, p) {
  if (!sorted.length) return 0;
  return sorted[Math.min(sorted.length - 1, Math.floor(p * sorted.length))];
}

async function runLoadTest({
  url = BASE_URL,
  stock = 25,
  requests = 200,
  concurrency = 40,
  storeId = 'store-loadtest',
  productId = `prod-lt-${Date.now()}`,
} = {}) {
  // Seed stock + users via eval hook
  const setupResp = await fetch(`${url}/api/eval/setup`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ store_id: storeId, product_id: productId, stock, users: concurrency }),
  });
  const setup = await setupResp.json();
  if (setupResp.status !== 200) {
    throw new Error(`Setup failed (${setupResp.status}): ${JSON.stringify(setup)}`);
  }

  const tokens = (setup.users || []).map((u) => u.token);
  const latencies = [];
  const statuses = {};
  let nextIdx = 0;
  let successes = 0;
  let serverErrors = 0;

  const startedAt = Date.now();

  async function worker(workerId) {
    const token = tokens[workerId % Math.max(tokens.length, 1)];
    while (true) {
      const idx = nextIdx++;
      if (idx >= requests) break;
      const t0 = performance.now();
      try {
        const resp = await fetch(`${url}/api/cart/reserve`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            ...(token ? { Authorization: `Bearer ${token}` } : {}),
          },
          body: JSON.stringify({ store_id: storeId, product_id: productId, qty: 1 }),
        });
        const dt = performance.now() - t0;
        latencies.push(dt);
        statuses[resp.status] = (statuses[resp.status] || 0) + 1;
        if (resp.status === 201) successes += 1;
        if (resp.status >= 500) serverErrors += 1;
      } catch {
        const dt = performance.now() - t0;
        latencies.push(dt);
        statuses.network_error = (statuses.network_error || 0) + 1;
        serverErrors += 1;
      }
    }
  }

  await Promise.all(Array.from({ length: concurrency }, (_, i) => worker(i)));

  const durationSec = Math.max((Date.now() - startedAt) / 1000, 0.001);
  latencies.sort((a, b) => a - b);

  const report = {
    timestamp: new Date().toISOString(),
    target: `${url}/api/cart/reserve`,
    store_id: storeId,
    product_id: productId,
    seeded_stock: stock,
    total_requests: requests,
    concurrency,
    duration_sec: Number(durationSec.toFixed(3)),
    rps: Number((requests / durationSec).toFixed(1)),
    p50_ms: Number(percentile(latencies, 0.5).toFixed(2)),
    p95_ms: Number(percentile(latencies, 0.95).toFixed(2)),
    p99_ms: Number(percentile(latencies, 0.99).toFixed(2)),
    reserved_ok: successes,
    oversell_count: Math.max(0, successes - stock),
    error_rate_pct: Number(((serverErrors / Math.max(requests, 1)) * 100).toFixed(2)),
    statuses,
    passed: successes <= stock && serverErrors === 0,
  };

  return report;
}

if (require.main === module) {
  const args = parseArgs(process.argv.slice(2));
  runLoadTest({
    url: args.url || BASE_URL,
    stock: Number(args.stock || 25),
    requests: Number(args.requests || 200),
    concurrency: Number(args.concurrency || 40),
  })
    .then((report) => {
      console.log(JSON.stringify(report, null, 2));
      if (!report.passed) process.exitCode = 1;
    })
    .catch((err) => {
      console.error('Load test failed:', err.message);
      process.exit(1);
    });
}

module.exports = { runLoadTest };

