'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { RedisAdapter } = require('../src/adapters/redis');
const { KafkaAdapter } = require('../src/adapters/kafka');
const { ElasticsearchAdapter } = require('../src/adapters/elasticsearch');

test('RedisAdapter falls back to in-memory cache and rate limiter', async () => {
  const redis = new RedisAdapter('');
  await redis.connect();
  assert.equal(redis.status().mode, 'memory-fallback');
  await redis.set('k1', 'v1', 10);
  assert.equal(await redis.get('k1'), 'v1');
  const rl1 = await redis.checkSlidingWindow('u1', 1);
  const rl2 = await redis.checkSlidingWindow('u1', 1);
  assert.equal(rl1.allowed, true);
  assert.equal(rl2.allowed, false);
});

test('KafkaAdapter reports stream-broker-fallback when unconfigured', async () => {
  const kafka = new KafkaAdapter({ brokers: '' });
  await kafka.connect();
  assert.equal(kafka.status().mode, 'stream-broker-fallback');
});

test('ElasticsearchAdapter indexes and fuzzy-searches locally', async () => {
  const es = new ElasticsearchAdapter({ url: '' });
  await es.indexDocument('p1', { product_id: 'p1', name: 'Festival Flash iPhone', category: 'Flash' });
  await es.indexDocument('p2', { product_id: 'p2', name: 'Fresh Malai Paneer', category: 'Dairy' });
  const res = await es.search('iphone');
  assert.equal(res.total, 1);
  assert.equal(res.hits[0].product_id, 'p1');
});
