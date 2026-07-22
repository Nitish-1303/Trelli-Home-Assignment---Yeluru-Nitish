import json
from datetime import timedelta
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from temporalio.client import Client
from app.config import settings
from app.logging_config import logger
from app.db import get_pool, close_pool, fetchrow, fetch
from app.workflows.order import OrderWorkflow
from app.models import CreateOrderRequest, AddressUpdatePayload

class DispatchFailedPayload(BaseModel):
    reason: str

_temporal_client = None

async def get_temporal_client() -> Client:
    global _temporal_client
    if _temporal_client is None:
        _temporal_client = await Client.connect(settings.TEMPORAL_HOST)
    return _temporal_client

@asynccontextmanager
async def lifespan(app: FastAPI):
    await get_pool()
    try:
        await get_temporal_client()
    except Exception as e:
        logger.warning(f"Could not connect to Temporal on startup: {e}")
    yield
    await close_pool()

app = FastAPI(
    title="Trellis Order Workflow API",
    description="Start, signal, and inspect order workflows.",
    version="1.0.0",
    lifespan=lifespan,
)

# ── Endpoints ─────────────────────────────────────────────────────────────────

@app.post("/orders", status_code=201, summary="Start an order workflow")
async def create_order(req: CreateOrderRequest):
    client = await get_temporal_client()
    try:
        await client.start_workflow(
            OrderWorkflow.run,
            args=[req.id, req.items_json, req.address_json],
            id=req.id,
            task_queue="order-tq",
            execution_timeout=timedelta(seconds=15),
        )
        logger.info(f"Started workflow for order {req.id}")
        return {"order_id": req.id, "status": "started"}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))

@app.post("/orders/{order_id}/approve", summary="Approve order (ManualReview signal)")
async def approve_order(order_id: str):
    client = await get_temporal_client()
    try:
        await client.get_workflow_handle(order_id).signal(OrderWorkflow.approve_order)
        return {"status": "signalled", "signal": "approve_order"}
    except Exception as e:
        raise HTTPException(status_code=404, detail=str(e))

@app.post("/orders/{order_id}/cancel", summary="Cancel order")
async def cancel_order(order_id: str):
    client = await get_temporal_client()
    try:
        await client.get_workflow_handle(order_id).signal(OrderWorkflow.cancel_order)
        return {"status": "signalled", "signal": "cancel_order"}
    except Exception as e:
        raise HTTPException(status_code=404, detail=str(e))

@app.post("/orders/{order_id}/address", summary="Update shipping address")
async def update_address(order_id: str, payload: AddressUpdatePayload):
    client = await get_temporal_client()
    try:
        await client.get_workflow_handle(order_id).signal(OrderWorkflow.update_address, payload.address)
        return {"status": "signalled", "signal": "update_address"}
    except Exception as e:
        raise HTTPException(status_code=404, detail=str(e))

@app.post("/orders/{order_id}/dispatch-failed", summary="Signal dispatch failure (triggers retry)")
async def dispatch_failed(order_id: str, payload: DispatchFailedPayload):
    client = await get_temporal_client()
    try:
        await client.get_workflow_handle(order_id).signal(OrderWorkflow.dispatch_failed, payload.reason)
        return {"status": "signalled", "signal": "dispatch_failed"}
    except Exception as e:
        raise HTTPException(status_code=404, detail=str(e))

async def _build_order_status(order_id: str) -> dict:
    order = await fetchrow(
        "SELECT id, state, address_json, items_json, created_at, updated_at FROM orders WHERE id = $1",
        order_id,
    )
    if not order:
        raise HTTPException(status_code=404, detail=f"Order {order_id} not found")

    payments = await fetch(
        "SELECT payment_id, status, amount, created_at FROM payments WHERE order_id = $1", order_id
    )
    events = await fetch(
        "SELECT id, type, payload_json, ts FROM events WHERE order_id = $1 ORDER BY ts ASC", order_id
    )

    client = await get_temporal_client()
    workflow_status = "COMPLETED_OR_TERMINATED"
    live_state = {}
    try:
        handle = client.get_workflow_handle(order_id)
        desc = await handle.describe()
        workflow_status = desc.status.name
        try:
            live_state = await handle.query(OrderWorkflow.get_status)
        except Exception:
            live_state = {}
    except Exception:
        pass

    order_dict = dict(order)
    for key in ("address_json", "items_json"):
        if order_dict.get(key):
            order_dict[key] = json.loads(order_dict[key])

    return {
        "order_id": order_id,
        "state": order_dict,
        "payments": [dict(p) for p in payments],
        "events": [
            {**dict(e), "payload_json": json.loads(e["payload_json"]) if e["payload_json"] else None}
            for e in events
        ],
        "temporal_status": workflow_status,
        "live_state": live_state,
    }


@app.get("/orders/{order_id}", summary="Inspect live order state")
async def get_order(order_id: str):
    return await _build_order_status(order_id)


@app.get("/orders/{order_id}/status", summary="Inspect live order state (alias)")
async def get_order_status(order_id: str):
    return await _build_order_status(order_id)
