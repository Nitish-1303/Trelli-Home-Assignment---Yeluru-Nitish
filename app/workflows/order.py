import asyncio
from datetime import timedelta
from temporalio import workflow
from temporalio.common import RetryPolicy

# Safe import for Temporal determinism checking
with workflow.unsafe.imports_passed_through():
    from app.activities.order import (
        validate_order_activity,
        update_address_activity,
        charge_payment_activity,
        record_event_activity,
        update_order_state_activity
    )
    from app.models import OrderState, EventType

@workflow.defn
class OrderWorkflow:
    def __init__(self) -> None:
        self._order_id = ""
        self._address_json = {}
        self._approved = False
        self._cancelled = False
        self._cancel_reason = ""
        self._address_updated = False
        self._dispatch_failed = False
        self._dispatch_failed_reason = ""

    @workflow.run
    async def run(self, order_id: str, items_json: dict, address_json: dict = None) -> str:
        self._order_id = order_id
        self._address_json = address_json or {}
        
        # 1. Validate Order
        is_valid = await workflow.execute_activity(
            validate_order_activity,
            args=[order_id, items_json, self._address_json],
            start_to_close_timeout=timedelta(seconds=5),
            retry_policy=RetryPolicy(
                maximum_attempts=3,
                initial_interval=timedelta(milliseconds=200),
                backoff_coefficient=2.0,
                maximum_interval=timedelta(seconds=1),
            )
        )
        
        if not is_valid:
            return OrderState.FAILED.value
            
        # 2. Transition to AWAITING_APPROVAL state and record event
        await workflow.execute_activity(
            update_order_state_activity,
            args=[order_id, OrderState.AWAITING_APPROVAL.value],
            start_to_close_timeout=timedelta(seconds=5),
        )
        await workflow.execute_activity(
            record_event_activity,
            args=[order_id, EventType.APPROVAL_REQUESTED.value],
            start_to_close_timeout=timedelta(seconds=5),
        )
        
        # Wait up to 5 seconds for a manual approval/cancel signal or address updates
        start_time = workflow.now()
        timeout_limit = timedelta(seconds=5)
        
        while not self._approved and not self._cancelled:
            elapsed = workflow.now() - start_time
            remaining = timeout_limit - elapsed
            if remaining <= timedelta(seconds=0):
                self._cancelled = True
                self._cancel_reason = "Manual approval timed out after 5 seconds"
                break
                
            self._address_updated = False
            try:
                await workflow.wait_condition(
                    lambda: self._approved or self._cancelled or self._address_updated,
                    timeout=remaining
                )
            except asyncio.TimeoutError:
                self._cancelled = True
                self._cancel_reason = "Manual approval timed out after 5 seconds"
                break
                
            if self._address_updated:
                # Update the address in the database via activity
                await workflow.execute_activity(
                    update_address_activity,
                    args=[order_id, self._address_json],
                    start_to_close_timeout=timedelta(seconds=5),
                )
                
        if self._cancelled:
            await workflow.execute_activity(
                update_order_state_activity,
                args=[order_id, OrderState.CANCELLED.value],
                start_to_close_timeout=timedelta(seconds=5),
            )
            await workflow.execute_activity(
                record_event_activity,
                args=[order_id, EventType.ORDER_CANCELLED.value, {"reason": self._cancel_reason}],
                start_to_close_timeout=timedelta(seconds=5),
            )
            return OrderState.CANCELLED.value
            
        # 3. Charge Payment
        payment_id = f"pay-{order_id}"
        
        # Calculate amount: sum up integer values of items, default if empty
        amount = sum(int(v) for v in items_json.values() if str(v).isdigit()) * 100
        if amount <= 0:
            amount = 1500  # Default to $15.00
            
        await workflow.execute_activity(
            charge_payment_activity,
            args=[order_id, payment_id, amount],
            start_to_close_timeout=timedelta(seconds=2),  # Tight timeout to quickly retry flaky network hangs
            retry_policy=RetryPolicy(
                maximum_attempts=3,
                initial_interval=timedelta(milliseconds=200),
                backoff_coefficient=2.0,
                maximum_interval=timedelta(seconds=1),
            )
        )
        
        # 4. Shipping Child Workflow loop
        shipping_success = False
        shipping_attempts = 0
        
        while not shipping_success and not self._cancelled:
            shipping_attempts += 1
            shipping_id = f"ship-{order_id}-{shipping_attempts}"
            self._dispatch_failed = False
            
            # Start child ShippingWorkflow asynchronously
            child_handle = await workflow.start_child_workflow(
                "ShippingWorkflow",
                args=[order_id, shipping_id, self._address_json],
                id=f"ship-child-{order_id}-{shipping_attempts}",
                task_queue="shipping-tq"
            )
            
            child_done = False
            async def wait_child():
                nonlocal child_done
                try:
                    await child_handle
                    child_done = True
                except Exception:
                    # Let the loop/wait handle any child failure or manual overrides
                    pass
            
            asyncio.create_task(wait_child())
            
            # Wait for either child success, manual cancel, or dispatch_failed signal
            await workflow.wait_condition(
                lambda: child_done or self._dispatch_failed or self._cancelled
            )
            
            if self._cancelled:
                break
                
            if self._dispatch_failed:
                await workflow.execute_activity(
                    record_event_activity,
                    args=[order_id, EventType.DISPATCH_FAILED.value, {"reason": self._dispatch_failed_reason}],
                    start_to_close_timeout=timedelta(seconds=5),
                )
                continue  # Go to next loop iteration (will generate new shipping ID and start new child)
                
            if child_done:
                shipping_success = True
                
        if self._cancelled:
            await workflow.execute_activity(
                update_order_state_activity,
                args=[order_id, OrderState.CANCELLED.value],
                start_to_close_timeout=timedelta(seconds=5),
            )
            await workflow.execute_activity(
                record_event_activity,
                args=[order_id, EventType.ORDER_CANCELLED.value, {"reason": "Cancelled during shipping"}],
                start_to_close_timeout=timedelta(seconds=5),
            )
            return OrderState.CANCELLED.value
            
        return OrderState.SHIPPED.value

    @workflow.signal
    def cancel_order(self) -> None:
        self._cancelled = True
        self._cancel_reason = "Customer cancelled order"

    @workflow.signal
    def update_address(self, address: str) -> None:
        self._address_json = {"address": address}
        self._address_updated = True

    @workflow.signal
    def approve_order(self) -> None:
        self._approved = True

    @workflow.signal
    def dispatch_failed(self, reason: str) -> None:
        self._dispatch_failed = True
        self._dispatch_failed_reason = reason
