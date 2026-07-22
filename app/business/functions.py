import asyncio
import random
import os
import json
from typing import Dict, Any
from app import db
from app.models import OrderState, EventType
from app.logging_config import logger

async def flaky_call() -> None:
    """Either raise an error or sleep long enough to trigger an activity timeout."""
    if os.getenv("SIMULATE_FLAKINESS", "true").lower() == "false":
        await asyncio.sleep(0.01)
        return

    rand_num = random.random()
    if rand_num < 0.33:
        raise RuntimeError("Forced failure for testing")
    if rand_num < 0.67:
        await asyncio.sleep(300)  # Expect the activity layer to time out before this completes

async def order_received(order_id: str, items_json: dict, address_json: dict = None) -> Dict[str, Any]:
    # 1. Simulate network flakiness first
    await flaky_call()
    
    # 2. DB write: insert new order record if it doesn't exist
    existing = await db.fetchrow("SELECT id FROM orders WHERE id = $1", order_id)
    if not existing:
        await db.execute(
            "INSERT INTO orders (id, state, address_json, items_json) VALUES ($1, $2, $3, $4)",
            order_id, OrderState.RECEIVED.value, json.dumps(address_json), json.dumps(items_json)
        )
        await db.execute(
            "INSERT INTO events (order_id, type) VALUES ($1, $2)",
            order_id, EventType.ORDER_RECEIVED.value
        )
    return {
        "order_id": order_id,
        "items": [{"sku": k, "qty": v} for k, v in items_json.items()],
        "address": address_json
    }

async def order_validated(order: Dict[str, Any]) -> bool:
    await flaky_call()
    
    if not order.get("items"):
        raise ValueError("No items to validate")
        
    order_id = order["order_id"]
    is_valid = True
    for item in order["items"]:
        if item.get("sku") == "invalid_item":
            is_valid = False
            
    # DB write: update validation status in DB
    new_state = OrderState.VALIDATED.value if is_valid else OrderState.FAILED.value
    await db.execute(
        "UPDATE orders SET state = $1, updated_at = NOW() WHERE id = $2",
        new_state, order_id
    )
    
    val_event = EventType.ORDER_VALIDATED.value if is_valid else "ORDER_VALIDATION_FAILED"
    await db.execute(
        "INSERT INTO events (order_id, type) VALUES ($1, $2)",
        order_id, val_event
    )
    return is_valid

async def payment_charged(order: Dict[str, Any], payment_id: str) -> Dict[str, Any]:
    """Charge payment after simulating an error/timeout first.
    You must implement your own idempotency logic in the activity or here.
    """
    order_id = order["order_id"]
    
    # 1. Idempotency Check: check payment record
    existing = await db.fetchrow("SELECT payment_id, status, amount FROM payments WHERE payment_id = $1", payment_id)
    if existing:
        logger.info(f"Idempotency hit: Payment {payment_id} already exists with status: {existing['status']}")
        if existing["status"] == "charged":
            return {"status": "charged", "amount": existing["amount"]}

    # 2. Simulate flakiness
    await flaky_call()
    
    # 3. Calculate amount
    amount = sum(int(i.get("qty", 1)) for i in order.get("items", [])) * 100
    if amount <= 0:
        amount = 1500  # Default to $15.00
        
    # 4. DB write: insert/update payment status
    await db.execute(
        """
        INSERT INTO payments (payment_id, order_id, status, amount)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (payment_id) DO UPDATE SET status = EXCLUDED.status, updated_at = NOW()
        """,
        payment_id, order_id, "charged", amount
    )
    
    await db.execute(
        "UPDATE orders SET state = $1, updated_at = NOW() WHERE id = $2",
        OrderState.PAYMENT_CHARGED.value, order_id
    )
    
    payload = json.dumps({"payment_id": payment_id, "amount": amount})
    await db.execute(
        "INSERT INTO events (order_id, type, payload_json) VALUES ($1, $2, $3)",
        order_id, EventType.PAYMENT_CHARGED.value, payload
    )
    
    return {"status": "charged", "amount": amount}

async def package_prepared(order: Dict[str, Any]) -> str:
    await flaky_call()
    
    order_id = order["order_id"]
    # DB write: mark package prepared in DB
    await db.execute(
        "UPDATE orders SET state = $1, updated_at = NOW() WHERE id = $2",
        OrderState.SHIPPING.value, order_id
    )
    await db.execute(
        "INSERT INTO events (order_id, type) VALUES ($1, $2)",
        order_id, EventType.PACKAGE_PREPARED.value
    )
    return "Package ready"

async def carrier_dispatched(order: Dict[str, Any]) -> str:
    order_id = order["order_id"]
    
    # Idempotency Check: check if already shipped
    existing = await db.fetchrow(
        "SELECT id FROM events WHERE order_id = $1 AND type = $2",
        order_id, EventType.ORDER_SHIPPED.value
    )
    if existing:
        return "Dispatched"

    await flaky_call()
    
    # DB write: record carrier dispatch status
    await db.execute(
        "INSERT INTO events (order_id, type, payload_json) VALUES ($1, $2, $3)",
        order_id, "CARRIER_DISPATCHED", json.dumps({"status": "Dispatched"})
    )
    return "Dispatched"

async def order_shipped(order: Dict[str, Any]) -> str:
    await flaky_call()
    
    order_id = order["order_id"]
    # DB write: update order status to shipped
    await db.execute(
        "UPDATE orders SET state = $1, updated_at = NOW() WHERE id = $2",
        OrderState.SHIPPED.value, order_id
    )
    await db.execute(
        "INSERT INTO events (order_id, type) VALUES ($1, $2)",
        order_id, EventType.ORDER_SHIPPED.value
    )
    return "Shipped"
