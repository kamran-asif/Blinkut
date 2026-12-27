# Event Schemas (`blinkut.events`)

All events are persisted in the Inventory transactional outbox (no dual writes) or published by Checkout, then delivered over the durable stream broker with consumer groups, visibility timeouts, idempotent `event_id` deduplication, retries, and a Dead-Letter Queue (DLQ).

## Envelope
```json
{
  "event_id": "evt_a1b2c3d4e5f60708",
  "type": "StockConfirmed",
  "key": "store-1:prod-1",
  "topic": "blinkut.events",
  "seq": 42,
  "partition": 2,
  "source": "inventory",
  "correlation_id": "req_12345678abcdef00",
  "timestamp": "2026-12-27T04:00:00.000Z",
  "payload": {}
}
```

## Event Types
- `StockSeeded`: `{ store_id, product_id, name, price_cents, available, reserved, sold }`
- `StockReserved`: `{ store_id, requested_store_id, fulfilled_from_fallback, distance_km, product_id, reservation_id, qty, user_id, available, reserved, sold }`
- `StockConfirmed`: `{ store_id, product_id, reservation_id, order_id, qty, available, reserved, sold }`
- `StockReleased`: `{ store_id, product_id, reservation_id, qty, reason, available, reserved, sold }`
- `OrderCreated`: `{ id, order_id, reservation_id, payment_id, store_id, product_id, qty, amount_cents, status }`
- `OrderConfirmed`: `{ order_id, reservation_id, store_id, product_id, qty, amount_cents, user_id, status, confirmed_at }`
- `OrderCancelled`: `{ order_id, reservation_id, store_id, product_id, qty, reason, status }`
- `NotificationTest`: `{ order_id, user_id, store_id, product_id, chaos_delay_ms?, poison?, poison_reason? }`

## DLQ Entry Schema
```json
{
  "dlq_id": "dlq_01ab23cd45ef",
  "topic": "blinkut.events",
  "group": "notification-worker",
  "event_id": "evt_...",
  "event_type": "NotificationTest",
  "attempts": 3,
  "max_retries": 3,
  "reason": "max_retries_exceeded",
  "error": "bad_schema_v1",
  "last_consumer_id": "notif_12345",
  "failed_at": "2026-12-27T04:05:00.000Z",
  "status": "PENDING_REPLAY",
  "replay_count": 0,
  "replayed_at": null,
  "event": { ... }
}
```
