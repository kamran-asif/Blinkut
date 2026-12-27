'use strict';

/**
 * Apache Kafka adapter (partitioned event bus producer/consumer).
 * Uses KAFKA_BROKERS + optional `kafkajs` when available; transparently falls
 * back to the built-in durable HTTP Stream Broker (src/broker/server.js) which
 * provides identical consumer-group, lease-reclaim, retry, and DLQ semantics.
 */

const { BrokerClient } = require('../broker/client');

class KafkaAdapter {
  constructor({ brokers = process.env.KAFKA_BROKERS, topic = process.env.KAFKA_TOPIC || 'blinkut.events' } = {}) {
    this.brokers = brokers ? brokers.split(',').map((s) => s.trim()).filter(Boolean) : [];
    this.topic = topic;
    this.mode = 'stream-broker-fallback';
    this.producer = null;
    this.fallback = new BrokerClient();
  }

  async connect() {
    if (!this.brokers.length) return this.mode;
    try {
      const { Kafka } = require('kafkajs');
      const kafka = new Kafka({ clientId: 'blinkut-flash-sale', brokers: this.brokers });
      this.producer = kafka.producer();
      await this.producer.connect();
      this.mode = 'kafka';
    } catch {
      this.producer = null;
      this.mode = 'stream-broker-fallback';
    }
    return this.mode;
  }

  async publish(event) {
    if (this.mode === 'kafka' && this.producer) {
      await this.producer.send({
        topic: this.topic,
        messages: [
          {
            key: String(event.key || event.event_id || ''),
            value: JSON.stringify(event),
            headers: {
              'x-event-type': String(event.type || ''),
              'x-correlation-id': String(event.correlation_id || ''),
            },
          },
        ],
      });
      return { backend: 'kafka', topic: this.topic, event_id: event.event_id };
    }
    const res = await this.fallback.publish(this.topic, event);
    return { backend: 'stream-broker-fallback', status: res.status, data: res.data };
  }

  status() {
    return {
      component: 'apache-kafka',
      mode: this.mode,
      topic: this.topic,
      configured: this.brokers.length > 0,
    };
  }
}

module.exports = { KafkaAdapter };
