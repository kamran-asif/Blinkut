'use strict';

const crypto = require('crypto');
const config = require('./config');

function signUserToken(userId, secret = config.authSecret) {
  const payload = Buffer.from(JSON.stringify({ sub: userId, iat: Math.floor(Date.now() / 1000) })).toString('base64url');
  const sig = crypto.createHmac('sha256', secret).update(payload).digest('base64url');
  return `${payload}.${sig}`;
}

function verifyUserToken(token, secret = config.authSecret) {
  if (!token || typeof token !== 'string') return null;
  const parts = token.split('.');
  if (parts.length !== 2) return null;
  const [payload, sig] = parts;
  const expected = crypto.createHmac('sha256', secret).update(payload).digest('base64url');
  const a = Buffer.from(sig);
  const b = Buffer.from(expected);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
  try {
    return JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
  } catch {
    return null;
  }
}

function signWebhook(rawBody, secret = config.webhookSecret, timestampSec = Math.floor(Date.now() / 1000)) {
  const bodyStr = Buffer.isBuffer(rawBody) ? rawBody.toString('utf8') : String(rawBody);
  const v1 = crypto.createHmac('sha256', secret).update(`${timestampSec}.${bodyStr}`).digest('hex');
  return `t=${timestampSec},v1=${v1}`;
}

function verifyWebhookSignature(headerValue, rawBody, secret = config.webhookSecret, toleranceSec = 300) {
  if (!headerValue || typeof headerValue !== 'string') {
    return { valid: false, reason: 'missing_signature_header' };
  }
  const parts = Object.fromEntries(
    headerValue.split(',').map((kv) => {
      const idx = kv.indexOf('=');
      return idx > 0 ? [kv.slice(0, idx).trim(), kv.slice(idx + 1).trim()] : ['', ''];
    })
  );
  const ts = parts.t;
  const v1 = parts.v1;
  if (!ts || !v1 || !/^\d+$/.test(ts)) {
    return { valid: false, reason: 'malformed_signature_header' };
  }
  const age = Math.abs(Math.floor(Date.now() / 1000) - Number(ts));
  if (toleranceSec > 0 && age > toleranceSec) {
    return { valid: false, reason: 'signature_timestamp_out_of_range' };
  }
  const bodyStr = Buffer.isBuffer(rawBody) ? rawBody.toString('utf8') : String(rawBody);
  const expected = crypto.createHmac('sha256', secret).update(`${ts}.${bodyStr}`).digest('hex');
  const a = Buffer.from(v1, 'utf8');
  const b = Buffer.from(expected, 'utf8');
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) {
    return { valid: false, reason: 'signature_mismatch' };
  }
  return { valid: true, timestamp: Number(ts) };
}

module.exports = {
  signUserToken,
  verifyUserToken,
  signWebhook,
  verifyWebhookSignature,
};
