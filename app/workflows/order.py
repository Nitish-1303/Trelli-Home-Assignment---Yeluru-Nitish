import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ChildWorkflowError

with workflow.unsafe.imports_passed_through():
    from app.activities.order import (
        charge_payment_activity,
        receive_order_activity,
        record_event_activity,
        update_address_activity,
        update_order_state_activity,
        validate_order_activity,
    )
    from app.models import EventType, OrderState
    from app.workflows.shipping import ShippingWorkflow

ACTIVITY_TIMEOUT = timedelta(seconds=2)
REVIEW_TIMEOUT = timedelta(seconds=10)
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
        self._new_address: dict | None = None
        self._dispatch_failed = False
        self._dispatch_failed_reason = ""
        self._shipping_attempts = 0
        self._recent_errors: list[str] = []

    @workflow.signal
    def approve_order(self) -> None:
        self._approved = True
        workflow.logger.info("Order approved via signal")

    @workflow.signal
    def cancel_order(self) -> None:
        self._cancelled = True
        self._cancel_reason = "Customer cancelled order"
        workflow.logger.info("Order cancelled via signal")

    @workflow.signal
    def update_address(self, address: str) -> None:
        self._new_address = {"address": address}
        workflow.logger.info(f"Address update signal received: {address}")

    @workflow.signal
    def dispatch_failed(self, reason: str) -> None:
        self._dispatch_failed = True
        self._dispatch_failed_reason = reason
        self._recent_errors.append(reason)
        workflow.logger.warning(f"Dispatch failed signal received: {reason}")

    @workflow.query
    def get_status(self) -> dict:
        step = "completed"
        if not self._approved and not self._cancelled:
            step = "manual_review"
        elif self._approved and self._shipping_attempts == 0:
            step = "payment_or_shipping_pending"
        elif self._shipping_attempts > 0 and not self._dispatch_failed:
            step = "shipping"
        elif self._dispatch_failed:
            step = "shipping_retry"
        if self._cancelled:
            step = "cancelled"
        return {
            "current_step": step,
            "shipping_attempts": self._shipping_attempts,
            "approved": self._approved,
            "cancelled": self._cancelled,
            "recent_errors": self._recent_errors[-5:],
        }

    @workflow.run
    async def run(self, order_id: str, items_json: dict, address_json: dict = None) -> str:
        order = await workflow.execute_activity(
            receive_order_activity,
            args=[order_id, items_json, address_json],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )

        is_valid = await workflow.execute_activity(
            validate_order_activity,
            args=[order],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )
        if not is_valid:
            return OrderState.FAILED.value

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

        try:
            await workflow.wait_condition(
                lambda: self._approved or self._cancelled,
                timeout=REVIEW_TIMEOUT,
            )
        except asyncio.TimeoutError:
            self._cancelled = True
            self._cancel_reason = "Approval timed out"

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

        payment_id = f"pay-{order_id}"
        await workflow.execute_activity(
            charge_payment_activity,
            args=[order, payment_id],
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )

        shipping_done = False
        while not shipping_done and not self._cancelled:
            self._shipping_attempts += 1
            self._dispatch_failed = False

            try:
                await workflow.execute_child_workflow(
                    ShippingWorkflow.run,
                    args=[order],
                    id=f"ship-{order_id}-{self._shipping_attempts}",
                    task_queue="shipping-tq",
                )
                shipping_done = True
            except ChildWorkflowError as exc:
                self._recent_errors.append(str(exc))
                if self._dispatch_failed:
                    await workflow.execute_activity(
                        record_event_activity,
                        args=[
                            order_id,
                            EventType.DISPATCH_FAILED.value,
                            {"reason": self._dispatch_failed_reason},
                        ],
                        start_to_close_timeout=timedelta(seconds=5),
                    )
                    workflow.logger.info(
                        f"Retrying shipping attempt {self._shipping_attempts + 1} after dispatch failure"
                    )
                    continue
                raise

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
