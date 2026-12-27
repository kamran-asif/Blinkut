'use strict';

const path = require('path');

const DATA_DIR = process.env.DATA_DIR || path.join(process.cwd(), '.data');

const config = {
  env: process.env.NODE_ENV || 'development',
  dataDir: DATA_DIR,
  enableEvalHooks: process.env.ENABLE_EVAL_HOOKS !== 'false',
  webhookSecret: process.env.PAYMENT_WEBHOOK_SECRET || 'whsec_aiopen_r2_test',
  authSecret: process.env.AUTH_SECRET || 'blinkut_internal_auth_secret_dev',
  serviceToken: process.env.INTERNAL_SERVICE_TOKEN || 'svc_blinkut_internal_token',

  ports: {
    gateway: Number(process.env.PORT || process.env.GATEWAY_PORT || 3000),
    catalog: Number(process.env.CATALOG_PORT || 3001),
    inventory: Number(process.env.INVENTORY_PORT || 3002),
    checkout: Number(process.env.CHECKOUT_PORT || 3003),
    broker: Number(process.env.BROKER_PORT || 3004),
    notification: Number(process.env.NOTIFICATION_PORT || 3005),
  },

  urls: {
    gateway: process.env.GATEWAY_URL || `http://127.0.0.1:${process.env.GATEWAY_PORT || 3000}`,
    catalog: process.env.CATALOG_URL || `http://127.0.0.1:${process.env.CATALOG_PORT || 3001}`,
    inventory: process.env.INVENTORY_URL || `http://127.0.0.1:${process.env.INVENTORY_PORT || 3002}`,
    checkout: process.env.CHECKOUT_URL || `http://127.0.0.1:${process.env.CHECKOUT_PORT || 3003}`,
    broker: process.env.BROKER_URL || `http://127.0.0.1:${process.env.BROKER_PORT || 3004}`,
    notification: process.env.NOTIFICATION_URL || `http://127.0.0.1:${process.env.NOTIFICATION_PORT || 3005}`,
  },

  // Broker & DLQ defaults
  broker: {
    visibilityTimeoutMs: Number(process.env.BROKER_VISIBILITY_TIMEOUT_MS || 2000),
    maxRetries: Number(process.env.BROKER_MAX_RETRIES || 3),
    reclaimIntervalMs: Number(process.env.BROKER_RECLAIM_INTERVAL_MS || 250),
  },

  // Inventory & Checkout defaults
  reservationTtlMs: Number(process.env.RESERVATION_TTL_MS || 60000),
  paymentTimeoutMs: Number(process.env.PAYMENT_TIMEOUT_MS || 30000),
  mockPaymentDelayMs: Number(process.env.MOCK_PAYMENT_DELAY_MS || 150),
  mockPaymentFailRate: Number(process.env.MOCK_PAYMENT_FAIL_RATE || 0),

  // Spike protection defaults
  rateLimitMaxPerSec: Number(process.env.RATE_LIMIT_MAX_PER_SEC || 500),
  waitingRoomMaxInFlight: Number(process.env.WAITING_ROOM_MAX_IN_FLIGHT || 200),
  catalogCacheTtlMs: Number(process.env.CATALOG_CACHE_TTL_MS || 5000),

  // Restock velocity defaults (Bonus)
  restock: {
    windowMinutes: Number(process.env.RESTOCK_WINDOW_MINUTES || 60),
    leadTimeMinutes: Number(process.env.RESTOCK_LEAD_TIME_MINUTES || 30),
    safetyBufferFactor: Number(process.env.RESTOCK_SAFETY_BUFFER || 1.5),
    targetCoverageMinutes: Number(process.env.RESTOCK_TARGET_COVERAGE_MINUTES || 180),
  },
};

module.exports = config;
