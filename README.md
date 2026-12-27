# Blinkut Flash Sale — Zero-Oversell Inventory Platform

A zero-dependency Node.js 20+ event-driven microservices architecture engineered for high-concurrency flash sales. Built to guarantee **zero overselling**, at-least-once broker delivery with idempotent consumer processing, automated **DLQ recovery**, **Haversine nearest-store fallback**, **velocity-based restock analytics**, **Agentic RAG AI Ops**, pluggable **Redis / Apache Kafka / Elasticsearch / LangGraph** scale adapters, and production **Kubernetes / Helm** deployment.

## Table of Contents

- [Key Highlights & Features](#key-highlights--features)
- [Architecture](#architecture)
- [High-Level Design (HLD)](#high-level-design-hld)
- [Low-Level Design (LLD)](#low-level-design-lld)
- [Data Design & State Machines](#data-design--state-machines)
- [API Design](#api-design)
- [Event & DLQ Schema Contracts](#event--dlq-schema-contracts)
- [Quick Start & Verification](#quick-start--verification)
- [Chaos Engineering & DLQ Operations](#chaos-engineering--dlq-operations)
- [Scale Stack (Redis, Kafka, Elasticsearch, LangGraph RAG)](#scale-stack-redis-kafka-elasticsearch-langgraph-rag)
- [Kubernetes & Helm Deployment](#kubernetes--helm-deployment)

---

## Key Highlights & Features

- **Zero External Dependencies:** Pure Node.js 20+ (`http`, `crypto`, `fs`, `path`, `child_process`) for minimal attack surface, fast cold starts, and predictable latency.
- **Zero-Oversell Guarantee (M2):** Atomic reserve/confirm/release protocol inside the Inventory service backed by reservation TTL expiration and transactional outbox publishing.
- **Checkout Saga & Idempotency (M3):** `Idempotency-Key` enforcement, HMAC-SHA256 webhook signature verification (`X-Signature`), delayed mock payment webhooks, and automatic stock release compensation on failure.
- **G1 Chaos Test:** Mid-flow consumer `SIGKILL` recovery (`tools/chaos-test.js`) proving automatic visibility-timeout reclaim, redelivery to a replacement consumer, zero message loss, and exactly-once side effects.
- **G2 Dead-Letter Queue (DLQ) & Replay Tool:** Automatic retry tracking, DLQ routing on `max_retries` exhaustion, REST endpoints (`/api/dlq`, `/api/dlq/replay`), and a standalone CLI (`tools/dlq-replay.js`).
- **M6 Load Test Evidence:** Built-in concurrent load test runner (`tools/load-test.js` & `POST /api/load-test/run`) reporting RPS, p50/p95/p99 latency, error rate, and `oversell_count: 0`.
- **M7 Observability & Agentic RAG AI Ops:** Structured JSON logs with `X-Correlation-Id`, Prometheus `/metrics`, and a 5-node RAG state graph (`POST /api/ai-ops/ask`) grounded in repo docs and live telemetry.
- **Bonus 1 — Nearest-Store Fulfilment:** Haversine great-circle distance ranking across dark stores with automatic fallback (`auto_fallback_nearest: true`) during cart reservation when the primary store is out of stock.
- **Bonus 2 — Sales Velocity Restock Suggestions:** Rolling-window confirmed sales velocity (`velocity_per_min`, `velocity_per_hour`), stockout ETA, reorder point, suggested restock quantity, and urgency ranking via `GET /api/analytics/restock-suggestions`.
- **Bonus 3 — Production Kubernetes & Helm:** Ready-to-deploy Helm chart (`deploy/helm/blinkut/`) featuring StatefulSet, Deployments, HPA, PDB, Ingress, NetworkPolicy, ConfigMap, Secret, and standalone `deploy/k8s/all-in-one.yaml`.
- **Live Storefront & Ops Dashboard:** Blinkut-style storefront (`GET /`) with `+91` mobile login modal, Change Location popover, split category sidebar, `% OFF` badges, price list footer, and Ops Dashboard (`GET /dashboard`).

---

## Architecture

Full architecture deep-dive (consistency model, hardest race condition, broker choice, G1/G2 reliability, trade-offs, and 10× bottlenecks): **[`ARCHITECTURE.md`](ARCHITECTURE.md)**.

```mermaid
flowchart LR
    Client["Client / Storefront / Load Test"] --> GW["API Gateway (:3000)\nAuth · Rate Limit · Waiting Room\nStorefront · Ops UI · RAG AI"]
    GW -->|"GET /products · /nearest\n/restock-suggestions"| CAT["Catalog Service (:3001)\nCQRS Read Model + TTL Cache"]
    GW -->|"POST /api/cart/reserve"| INV["Inventory Service (:3002)\nAtomic Stock + TTL + Outbox"]
    GW -->|"POST /api/checkout\nPOST /api/payments/webhook"| CO["Checkout Service (:3003)\nSaga + Idempotency + HMAC"]
    CO -->|"confirm / release"| INV
    INV -->|"Transactional Outbox"| BRK["Durable Broker (:3004)\nConsumer Groups · Lease Reclaim · DLQ"]
    CO -->|"Order Events"| BRK
    BRK -->|"catalog-projector"| CAT
    BRK -->|"notification-worker"| NOTIF["Notification Worker (:3005)\nIdempotent Consumer"]
    GW -.->|"Optional Scale Adapters"| SCALE["Redis · Apache Kafka\nElasticsearch · LangGraph RAG"]
```

- **Read/Write Separation (CQRS):** `catalog` serves cached read projections updated asynchronously via the broker, staying available even if `inventory` slows down.
- **Strong Write Consistency:** `inventory` is the single atomic writer per `(store_id, product_id)` with TTL reservations and a transactional outbox (zero dual writes).
- **Saga & Idempotency:** `checkout` coordinates reserve → delayed signed webhook → confirm/compensate with `Idempotency-Key` and HMAC-SHA256 `X-Signature`.
- **Event Backbone & DLQ:** `broker` guarantees durable ordering, visibility-timeout lease reclaim (G1), retry caps, and DLQ replay with payload patching (G2).
- **Pluggable Scale Layer:** Optional **Redis**, **Apache Kafka**, **Elasticsearch**, and **Python LangGraph RAG** adapters (`docker-compose.scale.yml`) with zero-dependency local fallbacks.

---

## High-Level Design (HLD)

### Service Topology (6 Microservices)

```text
                       [ Client / Storefront / Load Test ]
                                        │
                                        ▼
                       ┌─────────────────────────────────┐
                       │         gateway (:3000)         │
                       │  Auth · Rate Limit · Waiting Rm │
                       │  Storefront · Ops UI · RAG AI   │
                       └────────────────┬────────────────┘
                ┌───────────────────────┼───────────────────────┐
                ▼                       ▼                       ▼
     ┌────────────────────┐  ┌────────────────────┐  ┌────────────────────┐
     │   catalog (:3001)  │  │  checkout (:3003)  │  │  inventory (:3002) │
     │  CQRS Read Model   │  │   Saga + HMAC WH   │◄►│  Atomic Stock/TTL  │
     │  Cache · Geo · Vel │  │  Idempotency Keys  │  │   Transact Outbox  │
     └──────────▲─────────┘  └──────────┬─────────┘  └──────────┬─────────┘
                │                       │ Order Events          │ Outbox Flush
                │                       ▼                       ▼
                │            ┌─────────────────────────────────────┐
                └────────────┤            broker (:3004)           │
              catalog-proj   │  Topics · Consumer Groups · Reclaim │
                             │         Retries · DLQ/Replay        │
                             └──────────────────┬──────────────────┘
                                                │ Consume / Ack / Nack
                                                ▼
                                     ┌────────────────────┐
                                     │ notification(:3005)│
                                     │ Idempotent Exec    │
                                     └────────────────────┘
```

### Service Responsibilities

| Service | Port | Primary Responsibility | State / Storage |
|---|---:|---|---|
| **gateway** | `3000` | Unified HTTP entry point, `X-Correlation-Id` propagation, rate limiting & waiting room (`429`), storefront (`/`), ops dashboard (`/dashboard`), AI Ops RAG (`/api/ai-ops/ask`), search (`/api/search`), load test runner (`/api/load-test/run`). | Stateless |
| **catalog** | `3001` | CQRS read model with TTL cache, event replay (`POST /internal/replay-read-model`), Haversine nearest-store lookup, and rolling-window sales-velocity restock analytics. | Projected in-memory read model |
| **inventory** | `3002` | Single source of truth per `(store_id, product_id)`, atomic reserve/confirm/release with TTL sweeper, nearest-store fallback, and transactional outbox. | Durable atomic JSON state (`DATA_DIR/inventory-state.json`) |
| **checkout** | `3003` | Checkout saga (reserve → mock delayed payment → confirm/release), `Idempotency-Key` enforcement, HMAC-SHA256 `X-Signature` webhook verification, webhook dedup. | Durable JSON state (`DATA_DIR/checkout-state.json`) |
| **broker** | `3004` | Durable topic log (`blinkut.events`), deterministic partitioning by key, consumer groups, visibility timeouts, automatic lease reclaim, retries, and DLQ with replay API. | Durable append/snapshot state (`DATA_DIR/broker-state.json`, StatefulSet in K8s) |
| **notification** | `3005` | Idempotent event consumer with persisted `processedIds` ledger, chaos delay hook (G1), and poison-pill failure simulation (G2). | Durable ledger (`DATA_DIR/notifications.json`) |

---

## Low-Level Design (LLD)

### 1. Zero-Oversell Reservation Flow (Atomic Single-Writer)

1. Client sends `POST /api/cart/reserve` with `{ store_id, product_id, qty, auto_fallback_nearest }`.
2. Gateway applies sliding-window rate limiting and waiting-room backpressure (`429` + `Retry-After: 1`).
3. Inventory executes check-and-decrement inside a single synchronous event-loop turn:
   ```js
   if (rec.available >= qty) {
     rec.available -= qty;
     rec.reserved += qty;
     // create ACTIVE reservation with expires_at = Date.now() + ttlMs
     // enqueue StockReserved in transactional outbox
   }
   ```
4. If `available < qty` and `auto_fallback_nearest: true`, Inventory ranks all in-stock dark stores using Haversine distance and reserves atomically from the nearest store.
5. A background reaper scans expired `ACTIVE` reservations, returns `qty` from `reserved` back to `available`, marks them `EXPIRED`, and emits `StockReleased` via the outbox.

### 2. Broker Visibility Timeout & G1 Chaos Recovery

- **Lease Model:** On `POST /consume`, the broker adds the event to `pending` with `deliveredAt`, `consumerId`, `attempts`, and `visibilityTimeoutMs`.
- **SIGKILL Recovery (G1):**
  1. `consumer-A-victim` pulls `evt_chaos_3` (in-flight with delay) and is killed with `SIGKILL` before ACKing.
  2. The broker reclaimer detects `now - deliveredAt >= visibilityTimeoutMs` without ACK.
  3. Broker reclaims the expired lease, requeues the message, and redelivers it to `consumer-B-recovery`.
  4. `consumer-B-recovery` checks persisted `processedIds` (idempotency): unseen events execute and ACK; already-seen events skip side effects and ACK.
  5. **Result:** Zero message loss, `lag === 0`, exactly-once notification delivery.

### 3. G2 Dead-Letter Queue (DLQ) Routing

- On `POST /nack` or visibility-timeout exhaustion:
  - If `attempts < max_retries` → requeued for retry.
  - If `attempts >= max_retries` → atomically moved to `state.dlq` with `dlq_id`, `topic`, `group`, `event_id`, `attempts`, `reason`, `error`, `last_consumer_id`, and `failed_at`.
- Operators inspect, patch (e.g. `{"poison":false}`), and replay via HTTP API or `tools/dlq-replay.js`.

### 4. Bonus 1 — Haversine Nearest-Store Ranking

Distance $d$ between user coordinates $(\phi_1, \lambda_1)$ and store coordinates $(\phi_2, \lambda_2)$ with Earth radius $R = 6371\text{ km}$:

$$a = \sin^2\!\left(\frac{\Delta\phi}{2}\right) + \cos(\phi_1)\cos(\phi_2)\sin^2\!\left(\frac{\Delta\lambda}{2}\right), \quad d = 2R \cdot \operatorname{atan2}(\sqrt{a}, \sqrt{1-a})$$

### 5. Bonus 2 — Rolling-Window Restock Analytics

Tracks confirmed `StockConfirmed` sales events within a rolling window `window_minutes` (default `60`):

- `velocity_per_min = units_sold_in_window / window_minutes`
- `velocity_per_hour = velocity_per_min * 60`
- `estimated_stockout_minutes = available / velocity_per_min`
- `reorder_point = ceil(velocity_per_min * lead_time_minutes * safety_buffer_factor)`
- `suggested_restock_qty = max(0, ceil(velocity_per_min * target_coverage_minutes * safety_buffer_factor) - available)`
- Urgency tiers: `CRITICAL` → `HIGH` → `MEDIUM` → `LOW` → `HEALTHY`.

---

## Data Design & State Machines

### Data Model (ER Diagram)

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
        string name
        int price_cents
        int available
        int reserved
        int sold
    }
    RESERVATION {
        string reservation_id PK
        string store_id FK
        string requested_store_id
        bool fulfilled_from_fallback
        float distance_km
        string product_id FK
        int qty
        string user_id
        string status
        int expires_at
    }
    ORDER {
        string id PK
        string reservation_id FK
        string payment_id
        string store_id
        string product_id
        int qty
        int amount_cents
        string status
    }
    BROKER_EVENT {
        string event_id PK
        string topic
        string key
        int seq
        int partition
        string type
        string correlation_id
    }
    DLQ_ENTRY {
        string dlq_id PK
        string event_id FK
        string group
        int attempts
        string reason
        string error
        string status
    }
```

### Core Entities

```text
Store         : id (PK), name, lat, lng, city
StockRecord   : (store_id, product_id) (PK), name, price_cents, available, reserved, sold
Reservation   : reservation_id (PK), store_id, requested_store_id, fulfilled_from_fallback,
                distance_km, product_id, qty, user_id, status (ACTIVE|CONFIRMED|RELEASED|EXPIRED),
                created_at, expires_at
Order         : id (PK), reservation_id (FK), payment_id, store_id, product_id, qty,
                amount_cents, user_id, status (PENDING_PAYMENT|CONFIRMED|CANCELLED|FAILED)
OutboxEntry   : event (Envelope), published (bool), created_at
BrokerEvent   : event_id (PK), topic, key, seq, partition, type, correlation_id, payload
DlqEntry      : dlq_id (PK), topic, group, event_id, attempts, reason, error, status,
                replay_count, replayed_at, event
```

### Reservation State Machine

```text
                ┌───────────────┐
                │    ACTIVE     │
                └───┬───┬───┬───┘
            confirm │   │   │ TTL elapsed
       ┌────────────┘   │   └────────────┐
       ▼                │ fail/cancel    ▼
┌────────────┐          ▼         ┌────────────┐
│ CONFIRMED  │   ┌────────────┐   │  EXPIRED   │
└────────────┘   │  RELEASED  │   └────────────┘
                 └────────────┘
```

---

## API Design

Full OpenAPI 3.0 specification: [`docs/openapi.yaml`](docs/openapi.yaml).

### Key Endpoints

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/` | Blinkut-style live Storefront UI (`+91` login modal, Change Location popover, split category catalog, cart drawer, price list footer). |
| `GET` | `/dashboard` | Live Ops Dashboard (service health, KPIs, fallback checkout, G2 DLQ replay, restock table, M6 load test, M7 AI Ops). |
| `POST` | `/api/eval/setup` | Seeds stock and returns `{ users: [{ id, token }] }` (`ENABLE_EVAL_HOOKS=true`). |
| `POST` | `/api/auth/login` | Demo `+91` mobile login issuing a signed token. |
| `GET` | `/api/stores/:storeId/products` | Store products & live stock from CQRS read model (with cache `HIT`/`MISS`). |
| `GET` | `/api/stores/nearest?product_id=&lat=&lng=&qty=` | Dark stores ranked by Haversine distance with available stock. |
| `GET` | `/api/search?q=` | Full-text product search via Elasticsearch adapter (with local fallback). |
| `POST` | `/api/cart/reserve` | Atomically reserves stock (`201`, `409 SOLD_OUT`, `429 Retry-After`). Supports `auto_fallback_nearest: true`. |
| `POST` | `/api/checkout` | Starts checkout saga (`Idempotency-Key` required). |
| `POST` | `/api/payments/webhook` | Signed webhook (`X-Signature: t=<unix>,v1=<hex HMAC-SHA256>`). |
| `GET` | `/api/orders/:id` | Returns order status (`CONFIRMED` once paid, `CANCELLED` on failure). |
| `GET` | `/api/analytics/restock-suggestions` | Velocity-based restock recommendations. |
| `GET` | `/api/dlq` | Lists Dead-Letter Queue messages. |
| `POST` | `/api/dlq/replay` | Replays single/bulk DLQ entries with optional `patch_payload`. |
| `DELETE` | `/api/dlq/:dlqId` | Purges a DLQ entry. |
| `POST` | `/api/load-test/run` | Runs live concurrent load test and reports RPS, p50/p95/p99, `oversell_count: 0`. |
| `POST` | `/api/ai-ops/ask` | 5-node Agentic RAG AI Ops Copilot grounded in docs and live metrics. |
| `GET` | `/api/scale/status` | Reports active backends for Redis, Kafka, Elasticsearch, and LangGraph RAG. |
| `GET` | `/health` / `/metrics` | Liveness probe and Prometheus RED metrics (all services). |

---

## Event & DLQ Schema Contracts

Full schemas: [`docs/events.md`](docs/events.md).

```json
{
  "event_id": "evt_c7a19d2b",
  "type": "OrderConfirmed",
  "topic": "blinkut.events",
  "key": "store-koramangala:prod-iphone",
  "seq": 42,
  "partition": 2,
  "source": "checkout",
  "correlation_id": "req_4219f0",
  "timestamp": "2026-12-27T14:20:11.123Z",
  "payload": {
    "order_id": "ord_5501",
    "reservation_id": "res_88ab12",
    "store_id": "store-koramangala",
    "product_id": "prod-iphone",
    "qty": 1,
    "status": "CONFIRMED"
  }
}
```

---

## Quick Start & Verification

```bash
# Start all 6 services locally
npm start

# Run integration tests (M2, M3, M4, G2 DLQ replay, Bonus 1 & 2)
npm test

# Run G1 chaos test (kills notification consumer mid-flow & verifies recovery)
npm run chaos

# Run M6 concurrent load test
npm run loadtest
```

---

## Chaos Engineering & DLQ Operations

```bash
# List DLQ messages
node tools/dlq-replay.js list

# Inspect a specific DLQ item
node tools/dlq-replay.js inspect <dlq_id>

# Patch a poison payload and replay
node tools/dlq-replay.js replay --id <dlq_id> --patch '{"poison":false}'

# Replay all pending DLQ messages
node tools/dlq-replay.js replay --all

# Purge a DLQ entry
node tools/dlq-replay.js purge <dlq_id>
```

---

## Scale Stack (Redis, Kafka, Elasticsearch, LangGraph RAG)

Pluggable production adapters live under `src/adapters/` and `services/ai-agent/` with zero-dependency local fallbacks so the single-container deployment works seamlessly everywhere:

- **Redis:** [`src/adapters/redis.js`](src/adapters/redis.js) (`REDIS_URL`)
- **Apache Kafka:** [`src/adapters/kafka.js`](src/adapters/kafka.js) (`KAFKA_BROKERS`, `KAFKA_TOPIC`)
- **Elasticsearch:** [`src/adapters/elasticsearch.js`](src/adapters/elasticsearch.js) (`ELASTICSEARCH_URL`, `ES_INDEX`)
- **In-Process RAG Agentic AI Graph:** [`src/ai/rag-agent.js`](src/ai/rag-agent.js)
- **Python LangGraph Service:** [`services/ai-agent/agent.py`](services/ai-agent/agent.py)

```bash
docker compose -f docker-compose.scale.yml up --build
```

---

## Kubernetes & Helm Deployment

### Option 1: Helm Chart (Recommended)

```bash
helm upgrade --install blinkut ./deploy/helm/blinkut \
  --namespace blinkut \
  --create-namespace

kubectl get pods,svc,hpa,pdb,ingress -n blinkut
```

### Option 2: Standalone Kubernetes Manifests

```bash
kubectl apply -f deploy/k8s/all-in-one.yaml
```

---

## Environment, Test Logins & Feature Status

### Environment Configuration
Copy [`.env.example`](.env.example) to `.env` if you want to override ports, secrets, TTLs, or optional scale adapters (`REDIS_URL`, `KAFKA_BROKERS`, `ELASTICSEARCH_URL`).

### Test Logins
- **Storefront demo login (`/`):** Click **Login** and enter any 10-digit mobile number (e.g. `9876543210`) — issues a signed token via `POST /api/auth/login`.
- **Automated eval tokens:** `POST /api/eval/setup` with `{"store_id","product_id","stock","users":5}` returns `{ "users": [{ "id", "token" }] }`.
- **Payment webhook test secret:** `whsec_aiopen_r2_test` (`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`).

### Feature Status
| Feature | Status | Evidence |
|---|---|---|
| M1 Services, OpenAPI & Event Contracts | Done | `docs/openapi.yaml`, `docs/events.md` |
| M2 Atomic Inventory & Zero Oversell | Done | `npm test` (50 concurrent → 10 OK, 40 `409`) |
| M3 Checkout Saga, Idempotency & HMAC Webhook | Done | `npm test` |
| M4 Outbox, Idempotent Consumers & Replay | Done | `POST /internal/replay-read-model` |
| M5 Spike Protection & CQRS Cache | Done | Rate limit + `429 Retry-After` + TTL cache |
| M6 Load Test Evidence | Done | `npm run loadtest` (`oversell_count: 0`) |
| M7 Observability & Agentic RAG AI Ops | Done | `/metrics` + `POST /api/ai-ops/ask` |
| G1 Chaos Test (`SIGKILL` mid-flow recovery) | Done | `npm run chaos` (`lag: 0`, 5/5 delivered) |
| G2 Dead-Letter Queue & Replay Tool | Done | `tools/dlq-replay.js` + `/dashboard` |
| Bonus 1 Nearest-Store Fulfilment | Done | `GET /api/stores/nearest` + `auto_fallback_nearest` |
| Bonus 2 Sales-Velocity Restock Suggestions | Done | `GET /api/analytics/restock-suggestions` |
| Bonus 3 Kubernetes & Helm Manifests | Done | `deploy/helm/blinkut/`, `deploy/k8s/all-in-one.yaml` |
| Scale Adapters (Redis/Kafka/ES/LangGraph) | Ready | `src/adapters/`, `services/ai-agent/`, `docker-compose.scale.yml` |

### AI Usage Log
- Built and iterated with AI pair-programming assistance for scaffolding the 6-service architecture, writing integration/chaos/load tests, generating Kubernetes/Helm manifests, documenting HLD/LLD/API/event contracts, and wiring the Blinkut storefront UI, payment modal, and RAG AI Ops graph. All code, tests, and chaos recovery runs were executed and verified locally.

---

## Design Trade-offs

| Decision | Chosen Approach | Alternative Considered | Trade-off |
|---|---|---|---|
| **Inventory Consistency** | Single atomic writer + TTL reservations | Optimistic DB locking across replicas | Guarantees **0 oversell** with zero lock contention locally; requires sharding by `store_id` on PostgreSQL/Redis at 10× scale. |
| **Event Delivery** | Durable stream broker + transactional outbox + idempotent consumers | Direct synchronous HTTP calls | Eliminates dual writes and survives consumer crashes (G1); adds slight eventual-consistency lag (ms–seconds) on reads. |
| **Zero-Dependency Runtime** | Pure Node.js 20+ with pluggable Redis/Kafka/ES/LangGraph adapters | Hard dependency on Kafka + ES + Postgres at boot | Instant zero-config startup and free-tier cloud deploys; swap via `docker-compose.scale.yml` for horizontal scale. |
| **DLQ Recovery** | Automatic visibility-timeout reclaim + retry cap + patchable replay CLI | Drop failed events or infinite retry | Prevents poison pills from blocking partitions while keeping manual recovery safe and auditable. |
| **Nearest-Store Fallback** | Haversine distance ranking across dark stores | Reject request when local store hits `0` | Maximizes order fulfilment during festival spikes; may slightly increase delivery ETA when falling back to a neighboring store. |

---

## Required Endpoints Kept Exact

| Contract | Endpoint / Format | Status |
|---|---|---|
| Store Catalog | `GET /api/stores/:storeId/products` | Exact |
| Eval Setup | `POST /api/eval/setup` (`ENABLE_EVAL_HOOKS=true`) | Exact |
| Reserve Cart | `POST /api/cart/reserve` (`409` sold out, `429 Retry-After`) | Exact |
| Checkout | `POST /api/checkout` (`Idempotency-Key`) | Exact |
| Payment Webhook | `POST /api/payments/webhook` (`X-Signature: t=<unix>,v1=<hex HMAC-SHA256>`, secret `whsec_aiopen_r2_test`) | Exact |
| Order Status | `GET /api/orders/:id` (`CONFIRMED` once paid) | Exact |

---

## Additional Documentation

- **Architecture & Walkthrough:** [`ARCHITECTURE.md`](ARCHITECTURE.md)
- **OpenAPI 3.0 Spec:** [`docs/openapi.yaml`](docs/openapi.yaml)
- **Event & DLQ Schemas:** [`docs/events.md`](docs/events.md)
