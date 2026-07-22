import asyncio
from temporalio.client import Client
from temporalio.worker import Worker
from app.config import settings
from app.logging_config import logger
from app.db import get_pool, close_pool
from app.workflows.order import OrderWorkflow
from app.activities.order import (
    validate_order_activity,
    update_address_activity,
    charge_payment_activity,
    record_event_activity,
    update_order_state_activity
)

async def main():
    # Pre-initialize DB connection pool
    await get_pool()
    
    # Connect client
    logger.info(f"Connecting to Temporal at {settings.TEMPORAL_HOST}...")
    try:
        client = await Client.connect(settings.TEMPORAL_HOST)
    except Exception as e:
        logger.error(f"Failed to connect to Temporal: {e}")
        await close_pool()
        return
    
    # Setup worker
    worker = Worker(
        client,
        task_queue="order-tq",
        workflows=[OrderWorkflow],
        activities=[
            validate_order_activity,
            update_address_activity,
            charge_payment_activity,
            record_event_activity,
            update_order_state_activity
        ],
    )
    
    logger.info("Order Worker successfully started on queue 'order-tq'.")
    try:
        await worker.run()
    except asyncio.CancelledError:
        logger.info("Order Worker cancellation requested.")
    finally:
        await close_pool()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Shutdown via keyboard interrupt.")
