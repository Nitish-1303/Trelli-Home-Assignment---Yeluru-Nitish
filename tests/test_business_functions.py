import pytest
import os
from unittest.mock import AsyncMock, patch
from app import db

# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture(autouse=True)
def disable_flakiness(monkeypatch):
    monkeypatch.setenv("SIMULATE_FLAKINESS", "false")

@pytest.fixture(autouse=True)
def mock_db(monkeypatch):
    monkeypatch.setattr(db, "execute", AsyncMock(return_value="OK"))
    monkeypatch.setattr(db, "fetchrow", AsyncMock(return_value=None))
    monkeypatch.setattr(db, "fetch", AsyncMock(return_value=[]))

# ── Tests ─────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_order_received():
    from app.business.functions import order_received
    result = await order_received("ord-1", {"laptop": 1}, {"address": "123 Main St"})
    assert result["order_id"] == "ord-1"
    assert len(result["items"]) == 1

@pytest.mark.asyncio
async def test_order_validated_valid():
    from app.business.functions import order_validated
    order = {"order_id": "ord-1", "items": [{"sku": "ABC", "qty": 1}]}
    result = await order_validated(order)
    assert result is True

@pytest.mark.asyncio
async def test_order_validated_no_items():
    from app.business.functions import order_validated
    import pytest
    with pytest.raises(ValueError, match="No items"):
        await order_validated({"order_id": "ord-1", "items": []})

@pytest.mark.asyncio
async def test_payment_charged_success():
    from app.business.functions import payment_charged
    order = {"order_id": "ord-1", "items": [{"sku": "A", "qty": 2}]}
    result = await payment_charged(order, "pay-ord-1")
    assert result["status"] == "charged"
    assert result["amount"] == 200

@pytest.mark.asyncio
async def test_payment_charged_idempotency(monkeypatch):
    from app.business.functions import payment_charged
    # Simulate DB returning an existing charged payment
    monkeypatch.setattr(db, "fetchrow", AsyncMock(return_value={"payment_id": "pay-1", "status": "charged", "amount": 100}))
    order = {"order_id": "ord-1", "items": [{"sku": "A", "qty": 1}]}
    result = await payment_charged(order, "pay-1")
    # Should return immediately without calling flaky_call
    assert result["status"] == "charged"
    assert result["amount"] == 100

@pytest.mark.asyncio
async def test_package_prepared():
    from app.business.functions import package_prepared
    order = {"order_id": "ord-1", "items": []}
    result = await package_prepared(order)
    assert result == "Package ready"

@pytest.mark.asyncio
async def test_carrier_dispatched():
    from app.business.functions import carrier_dispatched
    order = {"order_id": "ord-1", "items": []}
    result = await carrier_dispatched(order)
    assert result == "Dispatched"

@pytest.mark.asyncio
async def test_order_shipped():
    from app.business.functions import order_shipped
    order = {"order_id": "ord-1", "items": []}
    result = await order_shipped(order)
    assert result == "Shipped"
