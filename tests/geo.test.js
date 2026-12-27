'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { DEFAULT_STORES, haversineKm, rankStoresByDistance } = require('../src/shared/geo');

test('haversineKm returns 0 for identical coordinates', () => {
  assert.equal(haversineKm(12.9784, 77.6408, 12.9784, 77.6408), 0);
});

test('rankStoresByDistance ranks Koramangala closer than Whitefield from Indiranagar', () => {
  const ranked = rankStoresByDistance(DEFAULT_STORES, 12.9784, 77.6408);
  assert.equal(ranked[0].id, 'store-indiranagar');
  const kora = ranked.findIndex((s) => s.id === 'store-koramangala');
  const wf = ranked.findIndex((s) => s.id === 'store-whitefield');
  assert.ok(kora < wf);
});
