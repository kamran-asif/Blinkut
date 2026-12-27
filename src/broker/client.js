'use strict';

const config = require('../shared/config');
const { httpRequest } = require('../shared/http');

class BrokerClient {
  constructor(baseUrl = config.urls.broker) {
    this.baseUrl = baseUrl.replace(/\/$/, '');
  }

  async publish(topic, eventOrEvents, correlationId) {
    const body = Array.isArray(eventOrEvents)
      ? { topic, events: eventOrEvents }
      : { topic, event: eventOrEvents };
    return httpRequest(`${this.baseUrl}/publish`, {
      method: 'POST',
      headers: correlationId ? { 'X-Correlation-Id': correlationId } : {},
      body,
    });
  }

  async consume({ topic = 'blinkut.events', group, consumerId, limit = 10, visibilityTimeoutMs }) {
    return httpRequest(`${this.baseUrl}/consume`, {
      method: 'POST',
      body: {
        topic,
        group,
        consumer_id: consumerId,
        limit,
        visibility_timeout_ms: visibilityTimeoutMs,
      },
    });
  }

  async ack({ topic = 'blinkut.events', group, eventId }) {
    return httpRequest(`${this.baseUrl}/ack`, {
      method: 'POST',
      body: { topic, group, event_id: eventId },
    });
  }

  async nack({ topic = 'blinkut.events', group, eventId, error, sendToDlq = false }) {
    return httpRequest(`${this.baseUrl}/nack`, {
      method: 'POST',
      body: { topic, group, event_id: eventId, error, send_to_dlq: sendToDlq },
    });
  }

  async listDlq({ topic, group, status } = {}) {
    const params = new URLSearchParams();
    if (topic) params.set('topic', topic);
    if (group) params.set('group', group);
    if (status) params.set('status', status);
    const qs = params.toString();
    return httpRequest(`${this.baseUrl}/dlq${qs ? `?${qs}` : ''}`);
  }

  async replayDlq({ dlqId, dlqIds, topic, group, patchPayload } = {}) {
    return httpRequest(`${this.baseUrl}/dlq/replay`, {
      method: 'POST',
      body: {
        dlq_id: dlqId,
        dlq_ids: dlqIds,
        topic,
        group,
        patch_payload: patchPayload,
      },
    });
  }

  async getStats() {
    return httpRequest(`${this.baseUrl}/stats`);
  }

  async getTopicEvents(topic = 'blinkut.events', fromSeq = 0) {
    return httpRequest(`${this.baseUrl}/topics/${encodeURIComponent(topic)}/events?from_seq=${fromSeq}`);
  }
}

module.exports = { BrokerClient };
