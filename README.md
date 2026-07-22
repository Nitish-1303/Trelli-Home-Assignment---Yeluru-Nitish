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

The application is structured into clearly separated layers:
*   **`app/business/functions.py`**: Business logic stubs with simulated flaky calls.
*   **`app/activities/`**: Database persistence, event log registration, and wrappers around business logic.
*   **`app/workflows/`**: Deterministic orchestration. All database calls and flaky external operations are strictly handled by activities to preserve determinism.
*   **`app/workers/`**: Separate workers running on different queues (`order-tq` and `shipping-tq`).
*   **`app/api/main.py`**: A FastAPI control dashboard that starts/signals workflows and returns unified tracking details from the database.

---

## Getting Started

### Prerequisites
*   Docker & Docker Compose
*   Python 3.10+

### Setup

1.  **Clone / Set up the workspace**:
    ```bash
    cd trellis-order-workflow
    ```

2.  **Start PostgreSQL & Temporal via Docker Compose**:
    ```bash
    docker compose up -d
    ```
    This initializes the database schema automatically from `migrations/001_initial.sql`.

3.  **Set up Python Virtual Environment**:
    ```bash
    python -m venv .venv
    # Windows:
    .venv\Scripts\activate
    # macOS/Linux:
    source .venv/bin/activate
    ```

4.  **Install dependencies**:
    ```bash
    pip install -r requirements.txt
    ```

---

## Running the Application

For a fully working demo, start the following three services concurrently:

1.  **Start the Order Worker**:
    ```bash
    .venv\Scripts\python -m app.workers.order_worker
    ```

2.  **Start the Shipping Worker**:
    ```bash
    .venv\Scripts\python -m app.workers.shipping_worker
    ```

3.  **Start the FastAPI API Server**:
    ```bash
    .venv\Scripts\uvicorn app.api.main:app --reload
    ```
    API will be active at `http://127.0.0.1:8000`. You can visit `http://127.0.0.1:8000/docs` to access the interactive Swagger UI.

---

## Verifying the Workflow & Failures

### 1. Trigger an Order
```bash
curl -X POST http://127.0.0.1:8000/orders \
  -H "Content-Type: application/json" \
  -d '{"id": "ord-001", "items_json": {"laptop": 1, "mouse": 2}, "address_json": {"address": "123 Main St"}}'
```

### 2. Monitor State
Query the status (this merges database state, payment tables, event logs, and Temporal workflow status):
```bash
curl http://127.0.0.1:8000/orders/ord-001
```

### 3. Signal Manual Approval
To proceed from `AWAITING_APPROVAL`, send an approve signal within **5 seconds** (or the workflow will automatically cancel the order):
```bash
curl -X POST http://127.0.0.1:8000/orders/ord-001/approve
```

Alternatively, you can test address updates or cancellations during approval:
*   **Update Address**: `curl -X POST http://127.0.0.1:8000/orders/ord-001/address -H "Content-Type: application/json" -d '{"address": "456 Oak Rd"}'`
*   **Cancel**: `curl -X POST http://127.0.0.1:8000/orders/ord-001/cancel`

### 4. Simulating Flaky Dispatch Failures
If shipping dispatch fails (which can be triggered via a signal for testing):
```bash
curl -X POST http://127.0.0.1:8000/orders/ord-001/dispatch-failed \
  -H "Content-Type: application/json" \
  -d '{"reason": "Carrier connection failed"}'
```
This forces the workflow to execute a retry cycle, creating a new child ShippingWorkflow run with an incremented shipping ID (`ship-ord-001-2`), demonstrating fault recovery.

---

## Fault Tolerance & Idempotency Design

*   **Tight Activity Timeouts**: Flaky business functions call `flaky_call()`, which can hang for 300 seconds. Activities are configured with `start_to_close_timeout=timedelta(seconds=2)` and a strict `RetryPolicy` (max 3 attempts). This forces Temporal to quickly timeout and retry/recover instead of blocking the workflow.
*   **Strict Activity Idempotency**: Before executing external flaky logic, activities check the PostgreSQL tables (`payments` or `events`). If a transaction with that ID is already recorded as successful/completed, the activity immediately returns the cached database record. This prevents duplicate credit card charges and double shipping dispatches in the event of worker crashes or retry loops.
