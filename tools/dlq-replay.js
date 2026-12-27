#!/usr/bin/env node
'use strict';

/**
 * G2: Dead-Letter Queue (DLQ) inspection & replay CLI tool.
 *
 * Usage:
 *   node tools/dlq-replay.js list [--topic blinkut.events] [--group notification-worker] [--status PENDING_REPLAY]
 *   node tools/dlq-replay.js inspect <dlq_id>
 *   node tools/dlq-replay.js replay --id <dlq_id> [--patch '{"poison":false}']
 *   node tools/dlq-replay.js replay --all [--topic blinkut.events] [--group notification-worker] [--patch '{"poison":false}']
 *   node tools/dlq-replay.js purge <dlq_id>
 */

const { httpRequest } = require('../src/shared/http');

const BROKER_URL = (process.env.BROKER_URL || 'http://127.0.0.1:3004').replace(/\/$/, '');

function parseArgs(argv) {
  const args = { _: [] };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a.startsWith('--')) {
      const key = a.slice(2);
      const next = argv[i + 1];
      if (!next || next.startsWith('--')) {
        args[key] = true;
      } else {
        args[key] = next;
        i += 1;
      }
    } else {
      args._.push(a);
    }
  }
  return args;
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const cmd = args._[0] || 'list';

  if (cmd === 'list') {
    const params = new URLSearchParams();
    if (args.topic) params.set('topic', args.topic);
    if (args.group) params.set('group', args.group);
    if (args.status) params.set('status', args.status);
    const res = await httpRequest(`${BROKER_URL}/dlq${params.toString() ? `?${params}` : ''}`);
    if (res.status !== 200) {
      console.error('Failed to list DLQ:', res.data);
      process.exit(1);
    }
    console.log(JSON.stringify({ total: res.data.count, items: res.data.items }, null, 2));
    return;
  }

  if (cmd === 'inspect') {
    const id = args._[1] || args.id;
    if (!id) {
      console.error('Usage: dlq-replay inspect <dlq_id>');
      process.exit(1);
    }
    const res = await httpRequest(`${BROKER_URL}/dlq/${encodeURIComponent(id)}`);
    if (res.status !== 200) {
      console.error('DLQ entry not found:', id);
      process.exit(1);
    }
    console.log(JSON.stringify(res.data, null, 2));
    return;
  }

  if (cmd === 'replay') {
    const patchPayload = args.patch ? JSON.parse(args.patch) : undefined;
    if (!args.all && !args.id) {
      console.error('Specify --id <dlq_id> or --all');
      process.exit(1);
    }
    const res = await httpRequest(`${BROKER_URL}/dlq/replay`, {
      method: 'POST',
      body: {
        dlq_id: args.id || undefined,
        topic: args.topic || undefined,
        group: args.group || undefined,
        patch_payload: patchPayload,
      },
    });
    if (res.status !== 200) {
      console.error('Replay failed:', res.data);
      process.exit(1);
    }
    console.log(JSON.stringify(res.data, null, 2));
    return;
  }

  if (cmd === 'purge') {
    const id = args._[1] || args.id;
    if (!id) {
      console.error('Usage: dlq-replay purge <dlq_id>');
      process.exit(1);
    }
    const res = await httpRequest(`${BROKER_URL}/dlq/${encodeURIComponent(id)}`, { method: 'DELETE' });
    console.log(JSON.stringify(res.data, null, 2));
    return;
  }

  console.error(`Unknown command: ${cmd}`);
  process.exit(1);
}

main().catch((err) => {
  console.error('dlq-replay error:', err.message);
  process.exit(1);
});
