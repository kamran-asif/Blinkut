'use strict';

/**
 * Elasticsearch adapter (full-text product catalog & log search).
 * Targets ELASTICSEARCH_URL REST API directly (zero npm deps needed!) and
 * falls back gracefully to in-memory inverted search when Elasticsearch is
 * not running.
 */

const { httpRequest } = require('../shared/http');

class ElasticsearchAdapter {
  constructor({ url = process.env.ELASTICSEARCH_URL, index = process.env.ES_INDEX || 'blinkut-products' } = {}) {
    this.url = url ? url.replace(/\/$/, '') : null;
    this.index = index;
    this.mode = this.url ? 'elasticsearch' : 'memory-fallback';
    this.docs = new Map();
  }

  async indexDocument(id, doc) {
    this.docs.set(String(id), { id: String(id), ...doc });
    if (!this.url) return { backend: 'memory-fallback', id };
    try {
      const res = await httpRequest(`${this.url}/${this.index}/_doc/${encodeURIComponent(id)}`, {
        method: 'PUT',
        body: doc,
        timeoutMs: 1500,
      });
      if (res.status >= 200 && res.status < 300) {
        this.mode = 'elasticsearch';
        return { backend: 'elasticsearch', id };
      }
    } catch {
      this.mode = 'memory-fallback';
    }
    return { backend: 'memory-fallback', id };
  }

  async search(query = '', { limit = 20 } = {}) {
    const q = String(query || '').trim().toLowerCase();

    if (this.url) {
      try {
        const res = await httpRequest(`${this.url}/${this.index}/_search`, {
          method: 'POST',
          timeoutMs: 1500,
          body: {
            size: limit,
            query: q
              ? {
                  multi_match: {
                    query: q,
                    fields: ['name^3', 'product_id^2', 'category', 'store_id', 'description'],
                    fuzziness: 'AUTO',
                  },
                }
              : { match_all: {} },
          },
        });
        if (res.status === 200 && Array.isArray(res.data?.hits?.hits)) {
          this.mode = 'elasticsearch';
          return {
            backend: 'elasticsearch',
            query: q,
            total: res.data.hits.total?.value ?? res.data.hits.hits.length,
            hits: res.data.hits.hits.map((h) => ({ id: h._id, score: h._score, ...h._source })),
          };
        }
      } catch {
        this.mode = 'memory-fallback';
      }
    }

    // In-memory scored fuzzy fallback
    const tokens = q ? q.split(/\s+/).filter(Boolean) : [];
    const results = [];
    for (const doc of this.docs.values()) {
      const hay = `${doc.name || ''} ${doc.product_id || ''} ${doc.category || ''} ${doc.store_id || ''} ${doc.description || ''}`.toLowerCase();
      if (!tokens.length) {
        results.push({ ...doc, score: 1 });
        continue;
      }
      let score = 0;
      for (const tok of tokens) {
        if (hay.includes(tok)) score += 1;
        if (String(doc.name || '').toLowerCase().includes(tok)) score += 2;
      }
      if (score > 0) results.push({ ...doc, score });
    }
    results.sort((a, b) => b.score - a.score);
    return {
      backend: 'memory-fallback',
      query: q,
      total: results.length,
      hits: results.slice(0, limit),
    };
  }

  status() {
    return {
      component: 'elasticsearch',
      mode: this.mode,
      index: this.index,
      configured: Boolean(this.url),
      indexed_docs: this.docs.size,
    };
  }
}

module.exports = { ElasticsearchAdapter };
