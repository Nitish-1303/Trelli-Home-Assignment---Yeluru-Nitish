import json
from temporalio import activity
from app.logging_config import logger
from app import db
from app.business.functions import order_received, order_validated, payment_charged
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
async def receive_order_activity(order_id: str, items_json: dict, address_json: dict = None) -> dict:
    logger.info(f"Activity: receiving order {order_id}")
    return await order_received(order_id, items_json, address_json)

@activity.defn
async def validate_order_activity(order: dict) -> bool:
    logger.info(f"Activity: validating order {order.get('order_id')}")
    return await order_validated(order)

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
async def charge_payment_activity(order: dict, payment_id: str) -> dict:
    logger.info(f"Activity: charging payment {payment_id} for order {order.get('order_id')}")
    return await payment_charged(order, payment_id)

@activity.defn
async def update_order_state_activity(order_id: str, state: str) -> None:
    logger.info(f"Updating order {order_id} state to {state}")
    await db.execute(
        "UPDATE orders SET state = $1, updated_at = NOW() WHERE id = $2",
        state, order_id
    )
