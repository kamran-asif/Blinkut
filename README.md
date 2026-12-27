# Blinkut Flash Sale — Zero-Oversell Inventory Platform

A zero-dependency Node.js 20+ microservices architecture built for the **Blinkut Flash Sale** problem statement, including:

- **G1 Chaos Test**: Kill a consumer mid-flow (`SIGKILL`) and prove automatic broker reclaim, redelivery to a replacement consumer, zero message loss, and exactly-once delivery.
- **G2 Dead-Letter Queue (DLQ) & Replay Tool**: Automatic retry tracking, DLQ routing on `max_retries` or visibility timeout exhaustion, HTTP endpoints (`/api/dlq`, `/api/dlq/replay`), and CLI tool (`tools/dlq-replay.js`).
- **Bonus 1 — Nearest-Store Fulfilment**: Haversine distance ranking across dark stores; `GET /api/stores/nearest` and automatic fallback during `POST /api/cart/reserve` with `auto_fallback_nearest: true`.
- **Bonus 2 — Restock Suggestions from Sales Velocity**: Rolling-window confirmed sales velocity (`units_per_min`, `units_per_hour`), estimated stockout ETA, reorder point, suggested restock quantity, and urgency ranking via `GET /api/analytics/restock-suggestions`.
- **Bonus 3 — Kubernetes & Helm Manifests**: Production-ready Helm chart (`deploy/helm/blinkut/`) with StatefulSet, Deployments, HPAs, PDBs, Ingress, NetworkPolicy, ConfigMap, Secret, and standalone `deploy/k8s/all-in-one.yaml`.

## Quick Start

```bash
# Start all 6 services locally (broker, inventory, catalog, checkout, notification, gateway)
npm start

# Run integration tests (M2, M3, M4, G2 DLQ replay, Bonus nearest-store, Bonus restock suggestions)
npm test

# Run G1 chaos test (kills notification consumer mid-flow and verifies recovery)
npm run chaos

# G2 DLQ CLI tool
node tools/dlq-replay.js list
node tools/dlq-replay.js inspect <dlq_id>
node tools/dlq-replay.js replay --id <dlq_id> --patch '{"poison":false}'
node tools/dlq-replay.js replay --all
node tools/dlq-replay.js purge <dlq_id>
```

## Kubernetes / Helm Deployment

```bash
# Helm chart
helm upgrade --install blinkut ./deploy/helm/blinkut --namespace blinkut --create-namespace

# Or raw Kubernetes manifests
kubectl apply -f deploy/k8s/all-in-one.yaml
```

## API & Event Contracts

- **Architecture & Walkthrough:** [`ARCHITECTURE.md`](ARCHITECTURE.md)
- OpenAPI 3.0 spec: [`docs/openapi.yaml`](docs/openapi.yaml)
- Event & DLQ schemas: [`docs/events.md`](docs/events.md)
