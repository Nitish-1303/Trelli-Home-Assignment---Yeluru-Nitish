import json
from temporalio import activity
from app.logging_config import logger
from app import db
from app.business.functions import validate_order_business, payment_charged
from app.models import OrderState, EventType

@activity.defn
async def record_event_activity(order_id: str, event_type: str, payload_json: dict = None) -> None:
    logger.info(f"Recording event: {event_type} for order: {order_id}")
    payload = json.dumps(payload_json) if payload_json else None
    await db.execute(
        "INSERT INTO events (order_id, type, payload_json) VALUES ($1, $2, $3)",
        order_id, event_type, payload
    )

@activity.defn
async def validate_order_activity(order_id: str, items_json: dict, address_json: dict = None) -> bool:
    logger.info(f"Validating order: {order_id}")
    
    # 1. Check if order exists, if not, create it
    existing = await db.fetchrow("SELECT id FROM orders WHERE id = $1", order_id)
    if not existing:
        await db.execute(
            "INSERT INTO orders (id, state, address_json, items_json) VALUES ($1, $2, $3, $4)",
            order_id, OrderState.RECEIVED.value, json.dumps(address_json), json.dumps(items_json)
        )
        # Record RECEIVED event directly
        await db.execute(
            "INSERT INTO events (order_id, type) VALUES ($1, $2)",
            order_id, EventType.ORDER_RECEIVED.value
        )
    
    # 2. Call the business validation logic
    is_valid = await validate_order_business(order_id, items_json)
    
    # 3. Update database state
    new_state = OrderState.VALIDATED.value if is_valid else OrderState.FAILED.value
    await db.execute(
        "UPDATE orders SET state = $1, updated_at = NOW() WHERE id = $2",
        new_state, order_id
    )
    
    # Record validation event
    val_event = EventType.ORDER_VALIDATED.value if is_valid else "ORDER_VALIDATION_FAILED"
    await db.execute(
        "INSERT INTO events (order_id, type) VALUES ($1, $2)",
        order_id, val_event
    )
    
    return is_valid

@activity.defn
async def update_address_activity(order_id: str, address_json: dict) -> None:
    logger.info(f"Updating address for order: {order_id} to: {address_json}")
    await db.execute(
        "UPDATE orders SET address_json = $1, updated_at = NOW() WHERE id = $2",
        json.dumps(address_json), order_id
    )
    payload = json.dumps(address_json)
    await db.execute(
        "INSERT INTO events (order_id, type, payload_json) VALUES ($1, $2, $3)",
        order_id, "ORDER_ADDRESS_UPDATED", payload
    )

@activity.defn
async def charge_payment_activity(order_id: str, payment_id: str, amount: int) -> dict:
    logger.info(f"Charging payment {payment_id} for order {order_id} of amount {amount}")
    
    # 1. Idempotency check: Has this payment been charged successfully before?
    existing = await db.fetchrow("SELECT payment_id, status FROM payments WHERE payment_id = $1", payment_id)
    if existing:
        logger.info(f"Idempotency hit: Payment {payment_id} already exists with status: {existing['status']}")
        if existing['status'] == "charged":
            return {"payment_id": payment_id, "status": "charged", "amount": amount}
    
    # 2. Call flaky payment business logic
    # This is where flaky timeouts or network hangs occur
    result = await payment_charged(order_id, payment_id, amount)
    
    # 3. Persist payment state & update order state
    await db.execute(
        """
        INSERT INTO payments (payment_id, order_id, status, amount)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (payment_id) DO UPDATE SET status = EXCLUDED.status, updated_at = NOW()
        """,
        payment_id, order_id, result["status"], amount
    )
    
    await db.execute(
        "UPDATE orders SET state = $1, updated_at = NOW() WHERE id = $2",
        OrderState.PAYMENT_CHARGED.value, order_id
    )
    
    # Record payment event
    payload = json.dumps({"payment_id": payment_id, "amount": amount})
    await db.execute(
        "INSERT INTO events (order_id, type, payload_json) VALUES ($1, $2, $3)",
        order_id, EventType.PAYMENT_CHARGED.value, payload
    )
    
    return result

@activity.defn
async def update_order_state_activity(order_id: str, state: str) -> None:
    logger.info(f"Updating order {order_id} state to {state}")
    await db.execute(
        "UPDATE orders SET state = $1, updated_at = NOW() WHERE id = $2",
        state, order_id
    )
