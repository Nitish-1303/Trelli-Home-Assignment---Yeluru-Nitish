import pytest
from app.business.functions import validate_order_business, payment_charged, shipping_dispatched

@pytest.mark.asyncio
async def test_validate_order_business():
    # Valid order
    res = await validate_order_business("ord-123", {"item1": 2, "item2": 5})
    assert res is True

    # Empty items
    res_empty = await validate_order_business("ord-124", {})
    assert res_empty is False

    # Invalid item
    res_invalid = await validate_order_business("ord-125", {"invalid_item": 1})
    assert res_invalid is False

@pytest.mark.asyncio
async def test_payment_charged_success(monkeypatch):
    # Disable flakiness for standard unit test
    monkeypatch.setenv("SIMULATE_FLAKINESS", "false")
    res = await payment_charged("ord-123", "pay-123", 1000)
    assert res["status"] == "charged"
    assert res["payment_id"] == "pay-123"
    assert res["amount"] == 1000

@pytest.mark.asyncio
async def test_shipping_dispatched_success(monkeypatch):
    # Disable flakiness for standard unit test
    monkeypatch.setenv("SIMULATE_FLAKINESS", "false")
    res = await shipping_dispatched("ord-123", "ship-123", {"address": "123 Main St"})
    assert res["status"] == "dispatched"
    assert res["shipping_id"] == "ship-123"
