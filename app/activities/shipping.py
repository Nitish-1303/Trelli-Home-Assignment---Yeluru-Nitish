from temporalio import activity
from app.logging_config import logger
from app.business.functions import package_prepared, carrier_dispatched, order_shipped

@activity.defn
async def prepare_package_activity(order: dict) -> str:
    logger.info(f"Activity: preparing package for order {order.get('order_id')}")
    return await package_prepared(order)

@activity.defn
async def dispatch_carrier_activity(order: dict) -> str:
    logger.info(f"Activity: dispatching carrier for order {order.get('order_id')}")
    return await carrier_dispatched(order)

@activity.defn
async def order_shipped_activity(order: dict) -> str:
    logger.info(f"Activity: marking order shipped {order.get('order_id')}")
    return await order_shipped(order)
