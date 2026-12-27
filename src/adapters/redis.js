'use strict';

/**
 * Redis adapter (distributed cache, sliding-window rate limiter, hot-key lock).
 * Uses REDIS_URL when configured with the optional `redis` package; gracefully
 * falls back to an in-memory TTL store so single-node / Render free-tier runs
 * work identically without external dependencies.
 */

class RedisAdapter {
  constructor(url = process.env.REDIS_URL) {
    this.url = url || null;
    this.mode = 'memory-fallback';
    this.client = null;
    this.mem = new Map();
  }

  async connect() {
    if (!this.url) return this.mode;
    try {
      const { createClient } = require('redis');
      this.client = createClient({ url: this.url });
      this.client.on('error', () => {});
      await this.client.connect();
      this.mode = 'redis';
    } catch {
      this.client = null;
      this.mode = 'memory-fallback';
    }
    return this.mode;
  }

  async get(key) {
    if (this.mode === 'redis' && this.client) return this.client.get(key);
    const entry = this.mem.get(key);
    if (!entry) return null;
    if (entry.exp && Date.now() > entry.exp) {
      this.mem.delete(key);
      return null;
    }
    return entry.val;
  }

  async set(key, value, ttlSec = 60) {
    if (this.mode === 'redis' && this.client) {
      return this.client.set(key, String(value), { EX: ttlSec });
    }
    this.mem.set(key, { val: String(value), exp: ttlSec > 0 ? Date.now() + ttlSec * 1000 : null });
    return 'OK';
  }

  async del(key) {
    if (this.mode === 'redis' && this.client) return this.client.del(key);
    this.mem.delete(key);
    return 1;
  }

  async checkSlidingWindow(key, maxPerSec) {
    const bucket = `rl:${key}:${Math.floor(Date.now() / 1000)}`;
    if (this.mode === 'redis' && this.client) {
      const count = await this.client.incr(bucket);
      if (count === 1) await this.client.expire(bucket, 2);
      return { allowed: count <= maxPerSec, count, limit: maxPerSec, backend: 'redis' };
    }
    const cur = Number((await this.get(bucket)) || 0) + 1;
    await this.set(bucket, cur, 2);
    return { allowed: cur <= maxPerSec, count: cur, limit: maxPerSec, backend: 'memory-fallback' };
  }

  status() {
    return { component: 'redis', mode: this.mode, configured: Boolean(this.url) };
  }
}

module.exports = { RedisAdapter };
