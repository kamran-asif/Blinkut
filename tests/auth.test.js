'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { signUserToken, verifyUserToken, signWebhook, verifyWebhookSignature } = require('../src/shared/auth');

test('user tokens round-trip and reject tampering', () => {
  const token = signUserToken('user_42', 'test_secret');
  const decoded = verifyUserToken(token, 'test_secret');
  assert.equal(decoded.sub, 'user_42');
  assert.equal(verifyUserToken(token + 'x', 'test_secret'), null);
  assert.equal(verifyUserToken(token, 'wrong_secret'), null);
});

test('webhook HMAC-SHA256 signature verifies valid and rejects invalid', () => {
  const body = JSON.stringify({ order_id: 'ord_1', status: 'PAID' });
  const sig = signWebhook(body, 'whsec_aiopen_r2_test');
  assert.equal(verifyWebhookSignature(sig, body, 'whsec_aiopen_r2_test').valid, true);
  assert.equal(verifyWebhookSignature('t=123,v1=bad', body, 'whsec_aiopen_r2_test').valid, false);
  assert.equal(verifyWebhookSignature('', body, 'whsec_aiopen_r2_test').valid, false);
});
