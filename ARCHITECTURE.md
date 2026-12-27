# Blinkut Flash Sale — Architecture

## Overview

Blinkut Flash Sale is a zero-oversell inventory and checkout platform designed to survive festival traffic spikes across 500 dark stores. It separates read and write traffic (CQRS), isolates stock mutations behind an atomic single-writer Inventory service with TTL reservations, coordinates payments via an idempotent Checkout saga, and synchronizes downstream services through a durable event broker with transactional outbox, automatic lease reclaim, and a Dead-Letter Queue (DLQ).

## System Architecture

```mermaid
flowchart LR
    Client["Client / Eval Harness"] --> GW["API Gateway (:3000)\nAuth · Rate Limit · Waiting Room\nAI Ops · Dashboard"]
    GW -->|"GET /api/stores/:id/products\n/nearest · /restock-suggestions"| CAT["Catalog Read Service (:3001)\nCQRS Read Model + TTL Cache"]
    GW -->|"POST /api/cart/reserve"| INV["Inventory Service (:3002)\nAtomic Stock + TTL + Outbox"]
    GW -->|"POST /api/checkout\nPOST /api/payments/webhook"| CO["Checkout Service (:3003)\nSaga + Idempotency + HMAC"]
    CO -->|"confirm / release"| INV
    INV -->|"Transactional Outbox"| BRK["Durable Stream Broker (:3004)\nConsumer Groups · Lease Reclaim · DLQ"]
    CO -->|"Order Events"| BRK
    BRK -->|"catalog-projector"| CAT
    BRK -->|"notification-worker"| NOTIF["Notification Worker (:3005)\nIdempotent Consumer"]
```

## Core Services

| Service | Port | Responsibility |
|---|---:|---|
| **API Gateway** | `3000` | Public entrypoint, correlation IDs, per-second rate limiter, waiting room (`429` + `Retry-After`), eval hooks (`ENABLE_EVAL_HOOKS`), AI Ops Copilot, live Ops Dashboard. |
| **Catalog (CQRS Read)** | `3001` | Read-optimized projections updated asynchronously from broker events, TTL cache with invalidation, full replay from event log, nearest-store geo lookup, sales-velocity restock suggestions. |
| **Inventory (Source of Truth)** | `3002` | Atomic reserve/confirm/release per `(store_id, product_id)` with reservation TTL reaper, transactional outbox (no dual writes), and Haversine nearest-store fallback. |
| **Checkout (Saga)** | `3003` | Orchestrates reserve → mock delayed payment → confirm/compensate with `Idempotency-Key` and `X-Signature` HMAC-SHA256 webhook verification (`whsec_aiopen_r2_test`). |
| **Durable Broker & DLQ** | `3004` | Persisted append-only topic log (`blinkut.events`), deterministic partitioning by key, consumer groups, visibility timeouts, automatic lease reclaim, retry caps, and DLQ with replay API/CLI. |
| **Notification Worker** | `3005` | Idempotent event consumer with persisted `processedIds`, chaos delay injection (G1), and poison-pill failure simulation (G2). |

## Data Model (ER Diagram)

```mermaid
erDiagram
    STORE ||--o{ STOCK_RECORD : holds
    STOCK_RECORD ||--o{ RESERVATION : reserves
    RESERVATION ||--o| ORDER : creates
    ORDER ||--o{ BROKER_EVENT : emits
    STOCK_RECORD ||--o{ BROKER_EVENT : emits
    BROKER_EVENT ||--o{ DLQ_ENTRY : dead_letters

    STORE {
        string id PK
        string name
        float lat
        float lng
        string city
    }
    STOCK_RECORD {
        string store_id PK
        string product_id PK
        int available
        int reserved
        int sold
    }
    RESERVATION {
        string reservation_id PK
        string store_id FK
        string requested_store_id
        bool fulfilled_from_fallback
        string product_id FK
        int qty
        string status
        int expires_at
    }
    ORDER {
        string id PK
        string reservation_id FK
        string payment_id
        int amount_cents
        string status
    }
    BROKER_EVENT {
        string event_id PK
        string topic
        string type
        int seq
        int partition
    }
    DLQ_ENTRY {
        string dlq_id PK
        string event_id FK
        string group
        int attempts
        string status
    }
```

## Key Trade-offs

| Decision | Chosen | Alternative | Trade-off |
|---|---|---|---|
| **Consistency** | Strong single-writer inventory + eventual CQRS reads | Global 2PC across services | Zero oversell and fast cached reads; needs store-level sharding at 10× write load. |
| **Event Backbone** | Zero-dep durable broker + optional Kafka adapter | Required Kafka/ZK cluster for local dev | Fast, deterministic G1/G2 demos; swap to Kafka/Redpanda via `docker-compose.scale.yml` for multi-node scale. |
| **Cache & Rate Limits** | In-process TTL + optional Redis adapter | Redis required at boot | Works everywhere including free-tier containers; use Redis for shared limits across replicas. |
| **DLQ Policy** | Retry cap + visibility reclaim + payload-patch replay | Infinite retry or drop | Isolates poison pills safely while keeping operators in control of recovery. |

## Walkthrough Deep-Dive

### 1. Consistency Model
- **Strong consistency on writes (Inventory):** Stock reservation, confirmation, and TTL release execute atomically on a single writer per `(store_id, product_id)`. Oversell count is strictly `0` under concurrent bursts (`50` concurrent reserves for `10` units → exactly `10` `201`, `40` `409`).
- **Eventual consistency on reads (Catalog & Notifications):** Read models and notifications update asynchronously via the durable broker. Catalog caches tolerate Inventory slowdowns/outages and can be rebuilt from scratch via `POST /internal/replay-read-model`.

### 2. Hardest Race Condition
- **Concurrent double-spend / duplicate webhook confirmation:** Solved by (a) atomic single-turn reserve check-and-decrement inside Inventory, (b) `Idempotency-Key` + `byReservation` dedup on `POST /api/checkout`, (c) `order_id:payment_id:status` dedup on `POST /api/payments/webhook`, and (d) state-transition guards on `confirm` and `release` so a reservation can never be both confirmed and released.

### 3. Why This Broker Design
- Uses a zero-dependency durable HTTP stream broker with Redis Streams semantics: consumer groups, in-flight pending entries list (PEL), visibility timeout lease reclaim, `max_retries`, and a first-class DLQ with payload-patching replay (`tools/dlq-replay.js`).
- Keeps local dev, CI, and container demos fast and deterministic while exposing standard Kubernetes/Helm deployment manifests (`deploy/helm/blinkut/`, `deploy/k8s/all-in-one.yaml`).

### 4. Reliability Features (G1 & G2)
- **G1 Chaos Test (`tools/chaos-test.js`):** Kills an active notification worker with `SIGKILL` mid-flight while `evt_chaos_3` is unacked. The broker reclaims expired leases automatically, a replacement worker consumes the redelivered message, and all 5 events finish delivered **exact-once** with `lag = 0`.
- **G2 DLQ & Replay (`tools/dlq-replay.js`):** Poison messages exceeding `max_retries` move to the DLQ with error metadata. Operators can `list`, `inspect`, `replay --id/--all --patch '{"poison":false}'`, or `purge` via CLI or the Gateway dashboard.

### 5. Bonus Features
- **Nearest-Store Fulfilment:** Haversine ranking across dark stores; `GET /api/stores/nearest` and `auto_fallback_nearest: true` on `POST /api/cart/reserve`.
- **Restock Suggestions from Sales Velocity:** Rolling-window confirmed sales velocity (`units_per_hour`), stockout ETA, reorder point, suggested restock quantity, and urgency ranking (`CRITICAL`/`HIGH`/`MEDIUM`/`LOW`/`HEALTHY`).
- **Kubernetes & Helm:** Complete Helm chart (`deploy/helm/blinkut/`) with StatefulSet, Deployments, HPAs, PDBs, Ingress, NetworkPolicy, ConfigMap, Secret, and raw `deploy/k8s/all-in-one.yaml`.

### 6. What Breaks First at 10× Scale
1. **Single-writer Inventory & JSON file persistence** becomes the write bottleneck — replace with **PostgreSQL** (`SELECT ... FOR UPDATE` / conditional `UPDATE ... WHERE available >= $qty` sharded by `store_id`) and **Redis** hot-key atomic Lua counters.
2. **Broker HTTP polling & JSON snapshot** becomes CPU/IO bound — swap to **Kafka/Redpanda** or **Redis Streams** partitioned by `product_id`.
3. **In-process rate limiter / waiting room** needs to move to a shared **Redis** sliding window at the Gateway/Ingress layer so horizontal replicas enforce global limits.

## Observability & AI Ops
- Structured JSON logs with propagated `X-Correlation-Id` across all services.
- Prometheus `/metrics` endpoints on every service (RED metrics, cache hits/misses, DLQ counts, reclaimed leases, load-shed counters).
- Live AI Ops Copilot (`POST /api/ai-ops/ask`) grounded in live broker stats, DLQ entries, Prometheus metrics, and restock velocity.
