# Trellis Order Workflow Orchestration

A fault-tolerant order processing and shipping orchestration system built with **FastAPI**, **Temporal**, and **PostgreSQL**.

## Architecture Overview

```
                    ┌──────────────────┐
                    │   FastAPI API     │
                    │  start / signal   │
                    │  query workflow   │
                    └─────────┬────────┘
                              │
                              ▼
                    ┌──────────────────┐
                    │ Temporal Server  │
                    │ localhost:7233   │
                    └───────┬──────┬───┘
                            │      │
                 order-tq   │      │ shipping-tq
                            ▼      ▼
                    ┌──────────┐ ┌──────────────┐
                    │ Order    │ │ Shipping     │
                    │ Worker   │ │ Worker       │
                    │          │ │              │
                    │ Order    │ │ Shipping     │
                    │ Workflow │ │ Workflow     │
                    │ Activities│ │ Activities  │
                    └────┬─────┘ └──────┬───────┘
                         │              │
                         └──────┬───────┘
                                ▼
                         ┌─────────────┐
                         │ PostgreSQL  │
                         │             │
                         │ orders      │
                         │ payments    │
                         │ events      │
                         └─────────────┘
```

### Workflow lifecycle

1. **OrderWorkflow** (parent, `order-tq`): `ReceiveOrder` → `ValidateOrder` → `ManualReview` (10s timer + `approve_order` signal) → `ChargePayment` → child **ShippingWorkflow**
2. **ShippingWorkflow** (child, `shipping-tq`): `PreparePackage` → `DispatchCarrier` → `OrderShipped`
3. Entire parent workflow completes within **15 seconds** (`execution_timeout=15s` on start)

### Signals

| Signal | Handler | Purpose |
|--------|---------|---------|
| `approve_order` | Parent | Proceed past manual review |
| `cancel_order` | Parent | Cancel before shipment completes |
| `update_address` | Parent | Update shipping address before dispatch |
| `dispatch_failed` | Parent | Retry shipping (from child on carrier failure, or via API for testing) |

## Project layout

```
├── app/
│   ├── api/main.py           # FastAPI control plane
│   ├── activities/           # Thin Temporal activity wrappers
│   ├── business/functions.py # Domain stubs + flaky_call()
│   ├── db.py                 # PostgreSQL pool
│   ├── workflows/            # OrderWorkflow + ShippingWorkflow
│   └── workers/              # order-tq and shipping-tq workers
├── migrations/001_initial.sql
├── scripts/                  # Helper launch scripts
├── tests/
├── docker-compose.yml
└── requirements.txt
```

---

## Getting Started

### Prerequisites

- Docker & Docker Compose
- Python 3.10+

### 1. Start Temporal + PostgreSQL

```bash
docker compose up -d
```

This starts:

- **PostgreSQL** on `localhost:5432` (auto-runs `migrations/001_initial.sql`)
- **Temporal** (`temporalio/auto-setup`) on `localhost:7233` (UI on `8233`)

### 2. Python environment

```bash
python -m venv .venv
# Windows
.venv\Scripts\activate
# macOS/Linux
source .venv/bin/activate

pip install -r requirements.txt
```

Copy `.env.example` to `.env` if you need custom connection strings.

### 3. Run workers and API

Open three terminals:

```bash
# Terminal 1 — order worker
python -m app.workers.order_worker

# Terminal 2 — shipping worker
python -m app.workers.shipping_worker

# Terminal 3 — API
uvicorn app.api.main:app --reload
```

Or on Windows PowerShell:

```powershell
.\scripts\start-all.ps1
```

API docs: `http://127.0.0.1:8000/docs`

---

## API usage

### Start an order

```bash
curl -X POST http://127.0.0.1:8000/orders \
  -H "Content-Type: application/json" \
  -d '{"id": "ord-001", "items_json": {"laptop": 1}, "address_json": {"address": "123 Main St"}}'
```

### Approve (required within 10 seconds)

```bash
curl -X POST http://127.0.0.1:8000/orders/ord-001/approve
```

### Update address (during manual review)

```bash
curl -X POST http://127.0.0.1:8000/orders/ord-001/address \
  -H "Content-Type: application/json" \
  -d '{"address": "456 Oak Rd"}'
```

### Cancel

```bash
curl -X POST http://127.0.0.1:8000/orders/ord-001/cancel
```

### Inspect state

```bash
curl http://127.0.0.1:8000/orders/ord-001/status
```

Returns DB state, payment records, event log, Temporal status, and live workflow query (`current_step`, retries, recent errors).

### Simulate dispatch failure (manual retry test)

```bash
curl -X POST http://127.0.0.1:8000/orders/ord-001/dispatch-failed \
  -H "Content-Type: application/json" \
  -d '{"reason": "Carrier connection failed"}'
```

In production flow, **ShippingWorkflow** signals the parent automatically when `DispatchCarrier` exhausts retries.

---

## Database schema rationale

| Table | Purpose |
|-------|---------|
| `orders` | Canonical order record and current lifecycle state |
| `payments` | Idempotent payment ledger keyed by `payment_id` (`ON CONFLICT` upsert) |
| `events` | Append-only audit trail for retries, cancellations, and state transitions |

**Why separate tables?**

- **orders** holds the latest snapshot for fast status queries.
- **payments** enforces idempotency — retried `ChargePayment` activities check `payment_id` before calling flaky external logic, preventing double charges.
- **events** provides a complete history independent of Temporal replay, useful for debugging flaky retries and manual review timeouts.

Indexes on `events(order_id)` and `orders(state)` support status lookups from the API.

---

## Fault tolerance design

- **Activity timeouts**: `start_to_close_timeout=2s` — `flaky_call()` may sleep 300s; Temporal times out and retries.
- **Retry policy**: max 3 attempts, exponential backoff (200ms → 1s cap).
- **Payment idempotency**: `INSERT ... ON CONFLICT (payment_id) DO UPDATE` in `payment_charged()`.
- **Shipping retry**: child signals parent `dispatch_failed(reason)`; parent starts a new child with incremented ID (`ship-{order_id}-{n}`).
- **Structured logging**: JSON logs for state transitions, retries, and idempotency hits.

---

## Running tests

Tests use Temporal's time-skipping test environment and mock the database layer.

```bash
pip install -r requirements.txt
pytest -v
```

Test coverage:

- Business function stubs (validation, idempotent payment, shipping stubs)
- Workflow integration: cancel, approve-to-ship, approval timeout auto-cancel

Flakiness is disabled in tests by patching `flaky_call()` to a no-op.

---

## Docker (optional app container)

```bash
docker compose up -d
docker build -t trellis-api .
docker run --network host trellis-api
```

Workers must still run locally (or as separate containers) on `order-tq` and `shipping-tq`.
