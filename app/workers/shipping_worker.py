import asyncio
from temporalio.client import Client
from temporalio.worker import Worker
from app.config import settings
from app.logging_config import logger
from app.db import get_pool, close_pool
from app.workflows.shipping import ShippingWorkflow
from app.activities.shipping import (
    prepare_package_activity,
    dispatch_shipping_activity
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
        task_queue="shipping-tq",
        workflows=[ShippingWorkflow],
        activities=[
            prepare_package_activity,
            dispatch_shipping_activity
        ],
    )
    
    logger.info("Shipping Worker successfully started on queue 'shipping-tq'.")
    try:
        await worker.run()
    except asyncio.CancelledError:
        logger.info("Shipping Worker cancellation requested.")
    finally:
        await close_pool()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Shutdown via keyboard interrupt.")
