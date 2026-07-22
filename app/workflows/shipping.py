from datetime import timedelta
from temporalio import workflow
from temporalio.common import RetryPolicy

# Import activities safely using imports_passed_through for Temporal determinism checking
with workflow.unsafe.imports_passed_through():
    from app.activities.shipping import prepare_package_activity, dispatch_shipping_activity

@workflow.defn
class ShippingWorkflow:
    @workflow.run
    async def run(self, order_id: str, shipping_id: str, address_json: dict) -> dict:
        # Prepare package activity (local database updates)
        await workflow.execute_activity(
            prepare_package_activity,
            args=[order_id],
            start_to_close_timeout=timedelta(seconds=5),
            retry_policy=RetryPolicy(
                maximum_attempts=3,
                initial_interval=timedelta(milliseconds=200),
                backoff_coefficient=2.0,
                maximum_interval=timedelta(seconds=1),
            )
        )
        
        # Dispatch shipping activity (flaky network call)
        result = await workflow.execute_activity(
            dispatch_shipping_activity,
            args=[order_id, shipping_id, address_json],
            start_to_close_timeout=timedelta(seconds=2),  # Tight timeout to handle flakiness
            retry_policy=RetryPolicy(
                maximum_attempts=3,
                initial_interval=timedelta(milliseconds=200),
                backoff_coefficient=2.0,
                maximum_interval=timedelta(seconds=1),
            )
        )
        return result
