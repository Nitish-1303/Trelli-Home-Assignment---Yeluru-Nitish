import asyncio
import random
import os
from app.logging_config import logger

async def flaky_call(action_name: str = "operation"):
    # Allow test configuration overrides
    simulate = os.getenv("SIMULATE_FLAKINESS", "true").lower() == "true"
    if not simulate:
        await asyncio.sleep(0.01)
        return

    hang_rate = float(os.getenv("FLAKY_HANG_RATE", "0.2"))  # 20% chance to hang by default
    fail_rate = float(os.getenv("FLAKY_FAIL_RATE", "0.2"))  # 20% chance to fail by default

    roll = random.random()
    if roll < hang_rate:
        logger.warning(f"[Flaky Network] {action_name} is hanging (simulating 300s sleep)...")
        await asyncio.sleep(300)
    elif roll < (hang_rate + fail_rate):
        logger.warning(f"[Flaky Network] {action_name} failed with connection error!")
        raise RuntimeError(f"Connection timed out/failed during {action_name}")
    
    # Simulate a small successful network latency
    await asyncio.sleep(0.05)

async def validate_order_business(order_id: str, items: dict) -> bool:
    # Basic validation
    if not items or len(items) == 0:
        logger.error(f"Validation failed for order {order_id}: Empty items list.")
        return False
    # Check for test trigger of invalid item
    if "invalid_item" in items:
        logger.error(f"Validation failed for order {order_id}: Contains invalid item.")
        return False
    return True

async def payment_charged(order_id: str, payment_id: str, amount: int) -> dict:
    # First, call flaky network simulation (e.g. Stripe/Adyen API)
    await flaky_call(f"charge_payment_for_order_{order_id}")
    return {
        "payment_id": payment_id,
        "order_id": order_id,
        "status": "charged",
        "amount": amount
    }

async def shipping_dispatched(order_id: str, shipping_id: str, address: dict) -> dict:
    # First, call flaky network simulation (e.g. UPS/FedEx API)
    await flaky_call(f"dispatch_shipping_for_order_{order_id}")
    return {
        "shipping_id": shipping_id,
        "order_id": order_id,
        "status": "dispatched"
    }
