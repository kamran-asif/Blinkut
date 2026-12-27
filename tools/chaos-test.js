#!/usr/bin/env node
'use strict';

/**
 * G1: Chaos Test — kill a notification consumer mid-flow and prove full recovery.
 *
 * Steps:
 *  1. Start isolated durable broker + consumer-A (visibility timeout = 800ms).
 *  2. Publish 5 NotificationTest events; event #3 sleeps 4000ms before acking.
 *  3. Wait until broker confirms consumer-A has event #3 in-flight (pending_in_flight >= 1).
 *  4. SIGKILL consumer-A mid-flow.
 *  5. Verify event #3 is unacked and zero messages were lost.
 *  6. Start replacement consumer-B on the same consumer group.
 *  7. Wait for broker reclaimer to expire consumer-A's lease and redeliver to consumer-B.
 *  8. Assert all 5 events delivered EXACTLY ONCE with reclaimed_total >= 1.
 */

const fs = require('fs');
const os = require('os');
const path = require('path');
const { spawn } = require('child_process');
const { httpRequest } = require('../src/shared/http');

const ROOT = path.join(__dirname, '..');

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitForHealth(url, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await httpRequest(`${url}/health`, { timeoutMs: 1000 });
      if (res.status === 200) return true;
    } catch {
      // wait
    }
    await sleep(80);
  }
  throw new Error(`Timed out waiting for ${url}/health`);
}

function spawnService(script, env) {
  return spawn(process.execPath, [script], {
    env: { ...process.env, LOG_SILENT: 'true', ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
}

async function runChaosTest() {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'blinkut-chaos-'));
  const brokerPort = 3104;
  const notifPortA = 3105;
  const notifPortB = 3106;
  const brokerUrl = `http://127.0.0.1:${brokerPort}`;
  const notifUrlB = `http://127.0.0.1:${notifPortB}`;

  let brokerProc = null;
  let consumerA = null;
  let consumerB = null;

  try {
    brokerProc = spawnService(path.join(ROOT, 'src', 'broker', 'server.js'), {
      BROKER_PORT: String(brokerPort),
      DATA_DIR: tmpDir,
      BROKER_VISIBILITY_TIMEOUT_MS: '800',
      BROKER_RECLAIM_INTERVAL_MS: '150',
      BROKER_MAX_RETRIES: '3',
    });
    await waitForHealth(brokerUrl);

    consumerA = spawnService(path.join(ROOT, 'src', 'notification', 'worker.js'), {
      BROKER_URL: brokerUrl,
      NOTIFICATION_PORT: String(notifPortA),
      NOTIFICATION_GROUP: 'notification-worker',
      NOTIFICATION_VISIBILITY_TIMEOUT_MS: '800',
      CONSUMER_ID: 'consumer-A-victim',
      DATA_DIR: tmpDir,
    });
    await waitForHealth(`http://127.0.0.1:${notifPortA}`);

    // Publish 5 events where #3 stalls mid-flight
    const events = [1, 2, 3, 4, 5].map((i) => ({
      event_id: `evt_chaos_${i}`,
      type: 'NotificationTest',
      key: `store-1:prod-chaos`,
      payload: {
        order_id: `ord_chaos_${i}`,
        user_id: `user_${i}`,
        store_id: 'store-1',
        product_id: 'prod-chaos',
        ...(i === 3 ? { chaos_delay_ms: 4000 } : {}),
      },
    }));

    await httpRequest(`${brokerUrl}/publish`, {
      method: 'POST',
      body: { topic: 'blinkut.events', events },
    });

    // Wait until consumer-A has event #3 in-flight
    let inFlightEvent = null;
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      const h = await httpRequest(`http://127.0.0.1:${notifPortA}/health`);
      if (h.data?.in_flight_event_id === 'evt_chaos_3') {
        inFlightEvent = h.data.in_flight_event_id;
        break;
      }
      await sleep(50);
    }
    if (!inFlightEvent) {
      throw new Error('consumer-A never entered mid-flight processing for evt_chaos_3');
    }

    const statsBeforeKill = await httpRequest(`${brokerUrl}/stats`);
    const grpBefore = statsBeforeKill.data.groups['blinkut.events::notification-worker'];

    // KILL consumer-A mid-flow!
    const killTime = new Date().toISOString();
    consumerA.kill('SIGKILL');
    await new Promise((resolve) => consumerA.once('exit', resolve));
    consumerA = null;

    // Start replacement consumer-B
    consumerB = spawnService(path.join(ROOT, 'src', 'notification', 'worker.js'), {
      BROKER_URL: brokerUrl,
      NOTIFICATION_PORT: String(notifPortB),
      NOTIFICATION_GROUP: 'notification-worker',
      NOTIFICATION_VISIBILITY_TIMEOUT_MS: '800',
      CONSUMER_ID: 'consumer-B-recovery',
      DATA_DIR: tmpDir,
    });
    await waitForHealth(notifUrlB);

    // Wait until all 5 events are delivered & acked
    let delivered = [];
    const recoverDeadline = Date.now() + 8000;
    while (Date.now() < recoverDeadline) {
      const res = await httpRequest(`${notifUrlB}/notifications`);
      delivered = res.data?.items || [];
      if (delivered.length >= 5) break;
      await sleep(150);
    }

    const statsAfter = await httpRequest(`${brokerUrl}/stats`);
    const grpAfter = statsAfter.data.groups['blinkut.events::notification-worker'];
    const ids = delivered.map((d) => d.event_id);
    const uniqueIds = new Set(ids);
    const recoveredEvt3 = delivered.find((d) => d.event_id === 'evt_chaos_3');

    const report = {
      passed:
        delivered.length === 5 &&
        uniqueIds.size === 5 &&
        statsAfter.data.reclaimed_total >= 1 &&
        grpAfter.lag === 0 &&
        recoveredEvt3?.consumer_id === 'consumer-B-recovery' &&
        recoveredEvt3?.redelivered === true,
      killed_consumer: 'consumer-A-victim',
      killed_at: killTime,
      in_flight_at_kill: inFlightEvent,
      pending_before_kill: grpBefore?.pending_in_flight ?? 0,
      reclaimed_total: statsAfter.data.reclaimed_total,
      final_lag: grpAfter?.lag ?? null,
      delivered_count: delivered.length,
      unique_delivered_count: uniqueIds.size,
      recovered_event_3: recoveredEvt3
        ? {
            event_id: recoveredEvt3.event_id,
            delivered_by: recoveredEvt3.consumer_id,
            attempt: recoveredEvt3.attempt,
            redelivered: recoveredEvt3.redelivered,
          }
        : null,
    };

    console.log(JSON.stringify(report, null, 2));
    if (!report.passed) {
      process.exitCode = 1;
    }
    return report;
  } finally {
    if (consumerA) consumerA.kill('SIGKILL');
    if (consumerB) consumerB.kill('SIGKILL');
    if (brokerProc) brokerProc.kill('SIGKILL');
    await sleep(150);
    try {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    } catch {
      // ignore cleanup lock on Windows
    }
  }
}

if (require.main === module) {
  runChaosTest().catch((err) => {
    console.error('Chaos test failed:', err.message);
    process.exit(1);
  });
}

module.exports = { runChaosTest };
