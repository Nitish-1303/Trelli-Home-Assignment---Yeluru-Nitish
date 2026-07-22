from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

with workflow.unsafe.imports_passed_through():
    from app.activities.shipping import (
        dispatch_carrier_activity,
        order_shipped_activity,
        prepare_package_activity,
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
        await workflow.execute_activity(
            prepare_package_activity,
            args=[order],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )

        try:
            await workflow.execute_activity(
                dispatch_carrier_activity,
                args=[order],
                start_to_close_timeout=ACTIVITY_TIMEOUT,
                retry_policy=RETRY,
            )
        except ActivityError as exc:
            reason = str(exc.cause) if exc.cause else str(exc)
            parent = workflow.info().parent
            if parent is not None:
                parent_handle = workflow.get_external_workflow_handle(parent.workflow_id)
                await parent_handle.signal("dispatch_failed", reason)
            workflow.logger.error(f"Carrier dispatch failed, signaled parent: {reason}")
            raise

        await workflow.execute_activity(
            order_shipped_activity,
            args=[order],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )
        return "SHIPPED"
