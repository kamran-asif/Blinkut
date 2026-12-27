'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { runRagAgent } = require('../src/ai/rag-agent');

test('runRagAgent executes 5-node state graph and cites RAG docs', async () => {
  const result = await runRagAgent({
    question: 'how should we scale to 10x with kafka and redis?',
    urls: {
      broker: 'http://127.0.0.1:59999',
      catalog: 'http://127.0.0.1:59999',
      inventory: 'http://127.0.0.1:59999',
      checkout: 'http://127.0.0.1:59999',
    },
  });
  assert.equal(result.intent, 'scaling_architecture');
  assert.equal(result.agent_trace.length, 5);
  assert.ok(result.rag_sources.length > 0);
  assert.ok(result.recommended_actions.length > 0);
});
