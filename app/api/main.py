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

# Define DispatchFailed request payload
class DispatchFailedPayload(BaseModel):
    reason: str

_temporal_client = None

async def get_temporal_client() -> Client:
    global _temporal_client
    if _temporal_client is None:
        logger.info(f"Connecting Temporal client to {settings.TEMPORAL_HOST}...")
        _temporal_client = await Client.connect(settings.TEMPORAL_HOST)
    return _temporal_client

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Initialize DB connection pool
    await get_pool()
    # Try to warm connection to Temporal server
    try:
        await get_temporal_client()
        logger.info("Temporal client warmed and ready.")
    except Exception as e:
        logger.warning(f"Could not connect to Temporal on startup: {e}")
    yield
    # Cleanup DB connection pool
    await close_pool()

app = FastAPI(
    title="Trellis Order Workflow Controller",
    description="FastAPI endpoint for triggering, signaling, and checking order workflows.",
    version="1.0.0",
    lifespan=lifespan
)

@app.post("/orders", status_code=201)
async def create_order(req: CreateOrderRequest):
    client = await get_temporal_client()
    try:
        # Start the OrderWorkflow execution.
        # We specify execution_timeout of 15 seconds as per the requirements.
        await client.start_workflow(
            OrderWorkflow.run,
            args=[req.id, req.items_json, req.address_json],
            id=req.id,
            task_queue="order-tq",
            execution_timeout=timedelta(seconds=15),
        )
        logger.info(f"Order workflow triggered successfully: ID {req.id}")
        return {"order_id": req.id, "status": "started"}
    except Exception as e:
        logger.error(f"Failed to start workflow for order {req.id}: {e}")
        raise HTTPException(status_code=400, detail=f"Failed to start workflow: {str(e)}")

@app.post("/orders/{order_id}/approve")
async def approve_order(order_id: str):
    client = await get_temporal_client()
    try:
        handle = client.get_workflow_handle(order_id)
        await handle.signal(OrderWorkflow.approve_order)
        logger.info(f"Signalled approve_order for ID {order_id}")
        return {"status": "success", "message": f"Approved order {order_id}"}
    except Exception as e:
        logger.error(f"Failed to signal approval for order {order_id}: {e}")
        raise HTTPException(status_code=404, detail=f"Workflow not running or not found: {str(e)}")

@app.post("/orders/{order_id}/cancel")
async def cancel_order(order_id: str):
    client = await get_temporal_client()
    try:
        handle = client.get_workflow_handle(order_id)
        await handle.signal(OrderWorkflow.cancel_order)
        logger.info(f"Signalled cancel_order for ID {order_id}")
        return {"status": "success", "message": f"Cancelled order {order_id}"}
    except Exception as e:
        logger.error(f"Failed to signal cancellation for order {order_id}: {e}")
        raise HTTPException(status_code=404, detail=f"Workflow not running or not found: {str(e)}")

@app.post("/orders/{order_id}/address")
async def update_address(order_id: str, payload: AddressUpdatePayload):
    client = await get_temporal_client()
    try:
        handle = client.get_workflow_handle(order_id)
        await handle.signal(OrderWorkflow.update_address, payload.address)
        logger.info(f"Signalled update_address for ID {order_id} to: {payload.address}")
        return {"status": "success", "message": f"Signalled address update for order {order_id}"}
    except Exception as e:
        logger.error(f"Failed to signal address update for order {order_id}: {e}")
        raise HTTPException(status_code=404, detail=f"Workflow not running or not found: {str(e)}")

@app.post("/orders/{order_id}/dispatch-failed")
async def dispatch_failed(order_id: str, payload: DispatchFailedPayload):
    client = await get_temporal_client()
    try:
        handle = client.get_workflow_handle(order_id)
        await handle.signal(OrderWorkflow.dispatch_failed, payload.reason)
        logger.info(f"Signalled dispatch_failed for ID {order_id} (reason: {payload.reason})")
        return {"status": "success", "message": f"Signalled dispatch failure for order {order_id}"}
    except Exception as e:
        logger.error(f"Failed to signal dispatch failure for order {order_id}: {e}")
        raise HTTPException(status_code=404, detail=f"Workflow not running or not found: {str(e)}")

@app.get("/orders/{order_id}")
async def get_order(order_id: str):
    # Fetch records from PostgreSQL
    order = await fetchrow("SELECT id, state, address_json, items_json, created_at, updated_at FROM orders WHERE id = $1", order_id)
    if not order:
        raise HTTPException(status_code=404, detail=f"Order {order_id} not found in database")
        
    payments = await fetch("SELECT payment_id, status, amount, created_at, updated_at FROM payments WHERE order_id = $1", order_id)
    events = await fetch("SELECT id, type, payload_json, ts FROM events WHERE order_id = $1 ORDER BY ts ASC", order_id)
    
    # Get current execution state from Temporal
    client = await get_temporal_client()
    handle = client.get_workflow_handle(order_id)
    try:
        desc = await handle.describe()
        workflow_status = desc.status.name
    except Exception:
        workflow_status = "COMPLETED_OR_TERMINATED"
        
    # Serialize json elements for response
    order_dict = dict(order)
    if order_dict.get("address_json"):
        order_dict["address_json"] = json.loads(order_dict["address_json"])
    if order_dict.get("items_json"):
        order_dict["items_json"] = json.loads(order_dict["items_json"])
        
    payments_list = [dict(p) for p in payments]
    events_list = []
    for ev in events:
        ev_dict = dict(ev)
        if ev_dict.get("payload_json"):
            ev_dict["payload_json"] = json.loads(ev_dict["payload_json"])
        events_list.append(ev_dict)
        
    return {
        "order_id": order_id,
        "database_state": order_dict,
        "payments": payments_list,
        "events": events_list,
        "temporal_workflow_status": workflow_status
    }
