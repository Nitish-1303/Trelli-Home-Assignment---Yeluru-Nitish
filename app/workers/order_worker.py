import asyncio
from temporalio.client import Client
from temporalio.worker import Worker
from app.config import settings
from app.logging_config import logger
from app.db import get_pool, close_pool
from app.workflows.order import OrderWorkflow
from app.activities.order import (
    receive_order_activity,
    validate_order_activity,
    update_address_activity,
    charge_payment_activity,
    update_order_state_activity,
    record_event_activity,
)

async def main():
    await get_pool()
    client = await Client.connect(settings.TEMPORAL_HOST)
    worker = Worker(
        client,
        task_queue="order-tq",
        workflows=[OrderWorkflow],
        activities=[
            receive_order_activity,
            validate_order_activity,
            update_address_activity,
            charge_payment_activity,
            update_order_state_activity,
            record_event_activity,
        ],
    )
    logger.info("Order Worker started on 'order-tq'")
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
