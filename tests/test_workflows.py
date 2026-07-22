import pytest
import asyncio
from unittest.mock import AsyncMock
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker
import app.db
from app.workflows.order import OrderWorkflow
from app.workflows.shipping import ShippingWorkflow
from app.activities.order import (
    validate_order_activity,
    update_address_activity,
    charge_payment_activity,
    record_event_activity,
    update_order_state_activity
)
from app.activities.shipping import (
    prepare_package_activity,
    dispatch_shipping_activity
)
from app.models import OrderState

@pytest.fixture(autouse=True)
def mock_db(monkeypatch):
    mock_execute = AsyncMock(return_value="INSERT 0 1")
    mock_fetchrow = AsyncMock(return_value=None)
    mock_fetch = AsyncMock(return_value=[])
    
    monkeypatch.setattr(app.db, "execute", mock_execute)
    monkeypatch.setattr(app.db, "fetchrow", mock_fetchrow)
    monkeypatch.setattr(app.db, "fetch", mock_fetch)
    return mock_execute, mock_fetchrow, mock_fetch

@pytest.mark.asyncio
async def test_order_workflow_cancel(monkeypatch):
    # Disable flakiness for unit tests
    monkeypatch.setenv("SIMULATE_FLAKINESS", "false")
    
    async with await WorkflowEnvironment.start_time_skipping() as env:
        # Use standard temporalio.worker.Worker class as context manager
        worker = Worker(
            env.client,
            task_queue="order-tq",
            workflows=[OrderWorkflow],
            activities=[
                validate_order_activity,
                update_address_activity,
                charge_payment_activity,
                record_event_activity,
                update_order_state_activity
            ]
        )
        async with worker:
            shipping_worker = Worker(
                env.client,
                task_queue="shipping-tq",
                workflows=[ShippingWorkflow],
                activities=[
                    prepare_package_activity,
                    dispatch_shipping_activity
                ]
            )
            async with shipping_worker:
                handle = await env.client.start_workflow(
                    OrderWorkflow.run,
                    args=["test-order-1", {"items": "3"}, {"address": "123 Main St"}],
                    id="test-order-1",
                    task_queue="order-tq"
                )
                
                # Wait 100ms and signal cancel
                await asyncio.sleep(0.1)
                await handle.signal(OrderWorkflow.cancel_order)
                
                result = await handle.result()
                assert result == OrderState.CANCELLED.value

@pytest.mark.asyncio
async def test_order_workflow_approval(monkeypatch):
    # Disable flakiness for unit tests
    monkeypatch.setenv("SIMULATE_FLAKINESS", "false")
    
    async with await WorkflowEnvironment.start_time_skipping() as env:
        worker = Worker(
            env.client,
            task_queue="order-tq",
            workflows=[OrderWorkflow],
            activities=[
                validate_order_activity,
                update_address_activity,
                charge_payment_activity,
                record_event_activity,
                update_order_state_activity
            ]
        )
        async with worker:
            shipping_worker = Worker(
                env.client,
                task_queue="shipping-tq",
                workflows=[ShippingWorkflow],
                activities=[
                    prepare_package_activity,
                    dispatch_shipping_activity
                ]
            )
            async with shipping_worker:
                handle = await env.client.start_workflow(
                    OrderWorkflow.run,
                    args=["test-order-2", {"item1": "2"}, {"address": "123 Main St"}],
                    id="test-order-2",
                    task_queue="order-tq"
                )
                
                # Wait 100ms and signal approve
                await asyncio.sleep(0.1)
                await handle.signal(OrderWorkflow.approve_order)
                
                result = await handle.result()
                assert result == OrderState.SHIPPED.value

