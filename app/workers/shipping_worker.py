import asyncio
from temporalio.client import Client
from temporalio.worker import Worker
from app.config import settings
from app.logging_config import logger
from app.db import get_pool, close_pool
from app.workflows.shipping import ShippingWorkflow
from app.activities.shipping import (
    prepare_package_activity,
    dispatch_carrier_activity,
    order_shipped_activity,
)

async def main():
    await get_pool()
    client = await Client.connect(settings.TEMPORAL_HOST)
    worker = Worker(
        client,
        task_queue="shipping-tq",
        workflows=[ShippingWorkflow],
        activities=[
            prepare_package_activity,
            dispatch_carrier_activity,
            order_shipped_activity,
        ],
    )
    logger.info("Shipping Worker started on 'shipping-tq'")
    try:
        await worker.run()
    except asyncio.CancelledError:
        pass
    finally:
        await close_pool()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
