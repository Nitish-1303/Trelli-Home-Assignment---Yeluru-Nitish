import json
from temporalio import activity
from app.logging_config import logger
from app import db
from app.business.functions import shipping_dispatched
from app.models import OrderState, EventType

@activity.defn
async def prepare_package_activity(order_id: str) -> None:
    logger.info(f"Preparing package for order: {order_id}")
    await db.execute(
        "UPDATE orders SET state = $1, updated_at = NOW() WHERE id = $2",
        OrderState.SHIPPING.value, order_id
    )
    await db.execute(
        "INSERT INTO events (order_id, type) VALUES ($1, $2)",
        order_id, EventType.PACKAGE_PREPARED.value
    )

@activity.defn
async def dispatch_shipping_activity(order_id: str, shipping_id: str, address_json: dict) -> dict:
    logger.info(f"Dispatching shipping {shipping_id} for order {order_id} to address: {address_json}")
    
    # 1. Idempotency Check: Has the order already been shipped?
    existing = await db.fetchrow(
        "SELECT id FROM events WHERE order_id = $1 AND type = $2",
        order_id, EventType.ORDER_SHIPPED.value
    )
    if existing:
        logger.info(f"Idempotency hit: Shipping for order {order_id} already marked as completed.")
        return {"shipping_id": shipping_id, "status": "dispatched"}
        
    # 2. Call the flaky shipping business function
    result = await shipping_dispatched(order_id, shipping_id, address_json)
    
    # 3. Update order state to SHIPPED and insert event
    await db.execute(
        "UPDATE orders SET state = $1, updated_at = NOW() WHERE id = $2",
        OrderState.SHIPPED.value, order_id
    )
    payload = json.dumps({"shipping_id": shipping_id, "address": address_json})
    await db.execute(
        "INSERT INTO events (order_id, type, payload_json) VALUES ($1, $2, $3)",
        order_id, EventType.ORDER_SHIPPED.value, payload
    )
    
    return result
