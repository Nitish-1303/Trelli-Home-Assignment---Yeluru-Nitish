import asyncio
from datetime import timedelta
from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from app.activities.order import (
        receive_order_activity,
        validate_order_activity,
        update_address_activity,
        charge_payment_activity,
        update_order_state_activity,
        record_event_activity,
    )
    from app.models import OrderState, EventType

ACTIVITY_TIMEOUT = timedelta(seconds=2)
RETRY = RetryPolicy(
    maximum_attempts=3,
    initial_interval=timedelta(milliseconds=200),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=1),
)

@workflow.defn
class OrderWorkflow:
    def __init__(self) -> None:
        self._approved = False
        self._cancelled = False
        self._cancel_reason = ""
        self._new_address: dict = None
        self._dispatch_failed = False
        self._dispatch_failed_reason = ""

    # ── Signals ──────────────────────────────────────────────────────────────

    @workflow.signal
    def approve_order(self) -> None:
        self._approved = True

    @workflow.signal
    def cancel_order(self) -> None:
        self._cancelled = True
        self._cancel_reason = "Customer cancelled order"

    @workflow.signal
    def update_address(self, address: str) -> None:
        self._new_address = {"address": address}

    @workflow.signal
    def dispatch_failed(self, reason: str) -> None:
        self._dispatch_failed = True
        self._dispatch_failed_reason = reason

    # ── Main Run ─────────────────────────────────────────────────────────────

    @workflow.run
    async def run(self, order_id: str, items_json: dict, address_json: dict = None) -> str:

        # ── Step 1: ReceiveOrder ─────────────────────────────────────────────
        order = await workflow.execute_activity(
            receive_order_activity,
            args=[order_id, items_json, address_json],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )

        # ── Step 2: ValidateOrder ────────────────────────────────────────────
        is_valid = await workflow.execute_activity(
            validate_order_activity,
            args=[order],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )

        if not is_valid:
            return OrderState.FAILED.value

        # ── Step 3: ManualReview — wait up to 5s for human approval ─────────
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

        # Wait for approve / cancel / address-update; auto-cancel after 5s
        try:
            await workflow.wait_condition(
                lambda: self._approved or self._cancelled,
                timeout=timedelta(seconds=5),
            )
        except asyncio.TimeoutError:
            self._cancelled = True
            self._cancel_reason = "Approval timed out"

        # Handle any pending address update before deciding
        if self._new_address:
            await workflow.execute_activity(
                update_address_activity,
                args=[order_id, self._new_address],
                start_to_close_timeout=timedelta(seconds=5),
            )
            order["address"] = self._new_address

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

        # ── Step 4: ChargePayment ────────────────────────────────────────────
        payment_id = f"pay-{order_id}"
        await workflow.execute_activity(
            charge_payment_activity,
            args=[order, payment_id],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )

        # ── Step 5: ShippingWorkflow (child, own task queue) ─────────────────
        shipping_attempts = 0
        shipping_done = False

        while not shipping_done and not self._cancelled:
            shipping_attempts += 1
            self._dispatch_failed = False

            child_done = False

            async def _run_child():
                nonlocal child_done
                try:
                    await workflow.execute_child_workflow(
                        "ShippingWorkflow",
                        args=[order],
                        id=f"ship-{order_id}-{shipping_attempts}",
                        task_queue="shipping-tq",
                    )
                    child_done = True
                except Exception as e:
                    workflow.logger.warning(f"Child shipping workflow failed: {e}")

            asyncio.create_task(_run_child())

            # Wait for child to finish, a dispatch_failed signal, or cancel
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
                continue  # Retry shipping with new child

            if child_done:
                shipping_done = True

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
