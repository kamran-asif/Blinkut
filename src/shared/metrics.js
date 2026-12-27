'use strict';

class MetricsRegistry {
  constructor(service) {
    this.service = service;
    this.counters = new Map();
    this.gauges = new Map();
    this.histograms = new Map();
  }

  _key(name, labels = {}) {
    const entries = Object.entries(labels).sort(([a], [b]) => a.localeCompare(b));
    return `${name}|${entries.map(([k, v]) => `${k}="${String(v).replace(/"/g, '\\"')}"`).join(',')}`;
  }

  inc(name, labels = {}, value = 1) {
    const key = this._key(name, labels);
    this.counters.set(key, (this.counters.get(key) || 0) + value);
  }

  setGauge(name, labels = {}, value = 0) {
    const key = this._key(name, labels);
    this.gauges.set(key, value);
  }

  observe(name, labels = {}, value = 0) {
    const key = this._key(name, labels);
    let rec = this.histograms.get(key);
    if (!rec) {
      rec = { count: 0, sum: 0, values: [] };
      this.histograms.set(key, rec);
    }
    rec.count += 1;
    rec.sum += value;
    rec.values.push(value);
    if (rec.values.length > 500) rec.values.shift();
  }

  snapshot() {
    const out = { service: this.service, counters: {}, gauges: {}, latency: {} };
    for (const [k, v] of this.counters.entries()) out.counters[k] = v;
    for (const [k, v] of this.gauges.entries()) out.gauges[k] = v;
    for (const [k, rec] of this.histograms.entries()) {
      const sorted = [...rec.values].sort((a, b) => a - b);
      const p = (q) => (sorted.length ? sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))] : 0);
      out.latency[k] = {
        count: rec.count,
        avgMs: rec.count ? Number((rec.sum / rec.count).toFixed(2)) : 0,
        p50Ms: p(0.5),
        p95Ms: p(0.95),
        p99Ms: p(0.99),
      };
    }
    return out;
  }

  toPrometheus() {
    const lines = [];
    for (const [key, value] of this.counters.entries()) {
      const [name, labels] = key.split('|');
      lines.push(`${name}{service="${this.service}"${labels ? ',' + labels : ''}} ${value}`);
    }
    for (const [key, value] of this.gauges.entries()) {
      const [name, labels] = key.split('|');
      lines.push(`${name}{service="${this.service}"${labels ? ',' + labels : ''}} ${value}`);
    }
    for (const [key, rec] of this.histograms.entries()) {
      const [name, labels] = key.split('|');
      const base = `service="${this.service}"${labels ? ',' + labels : ''}`;
      lines.push(`${name}_count{${base}} ${rec.count}`);
      lines.push(`${name}_sum{${base}} ${rec.sum.toFixed(2)}`);
    }
    return lines.join('\n') + '\n';
  }
}

module.exports = { MetricsRegistry };
