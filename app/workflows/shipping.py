from datetime import timedelta
from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

with workflow.unsafe.imports_passed_through():
    from app.activities.shipping import (
        prepare_package_activity,
        dispatch_carrier_activity,
        order_shipped_activity
    )

ACTIVITY_TIMEOUT = timedelta(seconds=2)
RETRY = RetryPolicy(
    maximum_attempts=3,
    initial_interval=timedelta(milliseconds=200),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=1),
)

@workflow.defn
class ShippingWorkflow:
    @workflow.run
    async def run(self, order: dict) -> str:
        # PreparePackage activity
        await workflow.execute_activity(
            prepare_package_activity,
            args=[order],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )

        # DispatchCarrier activity — raise failure so parent can signal/retry
        await workflow.execute_activity(
            dispatch_carrier_activity,
            args=[order],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )

        # Mark order shipped
        await workflow.execute_activity(
            order_shipped_activity,
            args=[order],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )

        return "SHIPPED"
