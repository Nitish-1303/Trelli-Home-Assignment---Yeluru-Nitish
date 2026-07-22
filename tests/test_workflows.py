import pytest
import asyncio
from unittest.mock import AsyncMock
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker
from app import db
from app.workflows.order import OrderWorkflow
from app.workflows.shipping import ShippingWorkflow
from app.activities.order import (
    receive_order_activity,
    validate_order_activity,
    update_address_activity,
    charge_payment_activity,
    update_order_state_activity,
    record_event_activity,
)
from app.activities.shipping import (
    prepare_package_activity,
    dispatch_carrier_activity,
    order_shipped_activity,
)
from app.models import OrderState

# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture(autouse=True)
def disable_flakiness(monkeypatch):
    monkeypatch.setenv("SIMULATE_FLAKINESS", "false")

@pytest.fixture(autouse=True)
def mock_db(monkeypatch):
    monkeypatch.setattr(db, "execute", AsyncMock(return_value="OK"))
    monkeypatch.setattr(db, "fetchrow", AsyncMock(return_value=None))
    monkeypatch.setattr(db, "fetch", AsyncMock(return_value=[]))

def _order_worker(client):
    return Worker(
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

def _shipping_worker(client):
    return Worker(
        client,
        task_queue="shipping-tq",
        workflows=[ShippingWorkflow],
        activities=[
            prepare_package_activity,
            dispatch_carrier_activity,
            order_shipped_activity,
        ],
    )

# ── Tests ─────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_order_workflow_cancel():
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with _order_worker(env.client):
            async with _shipping_worker(env.client):
                handle = await env.client.start_workflow(
                    OrderWorkflow.run,
                    args=["ord-cancel", {"laptop": 1}, {"address": "123 Main"}],
                    id="ord-cancel",
                    task_queue="order-tq",
                )
                await asyncio.sleep(0.1)
                await handle.signal(OrderWorkflow.cancel_order)
                result = await handle.result()
                assert result == OrderState.CANCELLED.value

@pytest.mark.asyncio
async def test_order_workflow_approval():
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with _order_worker(env.client):
            async with _shipping_worker(env.client):
                handle = await env.client.start_workflow(
                    OrderWorkflow.run,
                    args=["ord-approve", {"laptop": 1}, {"address": "456 Oak"}],
                    id="ord-approve",
                    task_queue="order-tq",
                )
                await asyncio.sleep(0.1)
                await handle.signal(OrderWorkflow.approve_order)
                result = await handle.result()
                assert result == OrderState.SHIPPED.value

@pytest.mark.asyncio
async def test_order_workflow_timeout_cancels():
    """Workflow auto-cancels when no approval arrives within 5 seconds."""
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with _order_worker(env.client):
            async with _shipping_worker(env.client):
                handle = await env.client.start_workflow(
                    OrderWorkflow.run,
                    args=["ord-timeout", {"laptop": 1}, None],
                    id="ord-timeout",
                    task_queue="order-tq",
                )
                # Do NOT send approval — let the 5s timer expire (time-skipping fast-forwards)
                result = await handle.result()
                assert result == OrderState.CANCELLED.value
